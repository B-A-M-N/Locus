"""Typed allowlisted outbound-header builder for the gateway -> upstream hop.

Why this module exists (P0): the gateway previously copied client headers to
upstreams nearly verbatim, which leaked gateway-control headers — notably
`X-Locus-Gateway-Status-Key`, the status credential — and let a client assert
gateway control-plane or served-backend identity to an upstream.  The fix is
a DENY-by-default allowlist: an incoming header crosses the boundary only if
it is explicitly allowed, and a small set of managed headers is always
recomputed by the gateway itself.

`extra_headers` is applied FIRST and is sanitized: provider metadata
(Referer, titles) may pass, but gateway-prefix, authentication,
transport-owned, and other protected headers are dropped from extras.
This closes the earlier override path where extras could replace
authentication or transport-owned values such as `Authorization`,
`Content-Length`, and `Connection`. Authentication and transport headers
are applied after extras and always win; metadata headers such as
`Referer` intentionally remain supplied by `extra_headers`.
"""

from __future__ import annotations

from typing import Dict, Mapping, Optional

#: Any incoming header whose lowercased name starts with this prefix is
#: dropped: a client must never be able to assert gateway control-plane or
#: served-backend identity to an upstream.
GATEWAY_HEADER_PREFIX = "x-fi-"
GATEWAY_HEADER_PREFIXES = ("x-locus-", GATEWAY_HEADER_PREFIX)

HOP_BY_HOP_HEADERS = frozenset({
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "proxy-connection", "te", "trailer", "transfer-encoding", "upgrade",
})

#: Headers the gateway computes itself or that must never be copied.
MANAGED_HEADERS = frozenset({
    "content-length", "host", "accept-encoding", "expect",
})

#: Client headers that may cross the gateway->upstream boundary.
ALLOWED_CLIENT_HEADERS = frozenset({
    "accept", "accept-language", "accept-charset", "user-agent", "content-type",
    "content-encoding", "anthropic-version", "anthropic-beta",
    "x-request-id", "x-client-request-id", "idempotency-key",
    "x-stainless-lang", "x-stainless-package-version", "x-stainless-os",
    "x-stainless-arch", "x-stainless-runtime", "x-stainless-runtime-version",
    "x-stainless-retry-count", "x-goog-api-client",
})

_COOKIE_HEADERS = frozenset({"cookie", "cookie2", "set-cookie"})
_CLIENT_CREDENTIAL_HEADERS = frozenset({"authorization", "x-api-key"})

#: Headers a provider `extra_headers` mapping may never claim.
#: Authentication, transport-owned, gateway-control, and cookie headers are
#: always applied by the gateway itself, after extras. Cookies are included
#: because the client path deliberately strips them: a cookie is a session
#: credential, and the outbound policy is deny-by-default, so no metadata
#: mapping may reintroduce a header class the client path refuses to
#: forward. This keeps ONE rule for the whole gateway->upstream hop.
_PROTECTED_OUTBOUND_HEADERS = frozenset(
    set(_CLIENT_CREDENTIAL_HEADERS)
    | set(MANAGED_HEADERS)
    | set(HOP_BY_HOP_HEADERS)
    | set(_COOKIE_HEADERS)
    | {"connection", "accept-encoding", "host", "proxy-authorization"}
)


def provider_extra_headers_allowed(name: str) -> bool:
    """Whether a provider metadata mapping may claim this header name.

    The shared owner of the outbound policy. Adapters that apply their own
    metadata outside :func:`build_outbound_headers` use this so there is
    exactly one rule for what may cross the gateway->upstream hop.
    """
    try:
        lowered = str(name).lower()
    except Exception:
        return False
    if lowered.startswith(GATEWAY_HEADER_PREFIXES):
        return False
    return lowered not in _PROTECTED_OUTBOUND_HEADERS

#: How a MANAGED upstream credential is injected into the outbound headers.
#: The values mirror gateway.providers.base.AuthScheme but are declared
#: here as plain strings so that gateway.security stays a leaf package:
#: gateway.providers.base imports this module, so a reverse dependency
#: would be an import cycle.
AUTH_SCHEME_BEARER = "bearer"
AUTH_SCHEME_X_API_KEY = "x-api-key"
AUTH_SCHEME_NONE = "none"
KNOWN_AUTH_SCHEMES = (
    AUTH_SCHEME_BEARER,
    AUTH_SCHEME_X_API_KEY,
    AUTH_SCHEME_NONE,
)

#: The outbound header name each scheme writes the managed credential into.
AUTH_SCHEME_HEADER_NAMES = {
    AUTH_SCHEME_BEARER: "Authorization",
    AUTH_SCHEME_X_API_KEY: "X-Api-Key",
}


def build_outbound_headers(
    incoming: Mapping[str, str],
    *,
    upstream_api_key: str = "",
    auth_scheme: str = AUTH_SCHEME_BEARER,
    body_length: int = 0,
    extra_headers: Optional[Mapping[str, str]] = None,
    managed_route: bool = False,
) -> Dict[str, str]:
    """Build the headers to send upstream from the incoming request headers.

    Rules (in order):
      1. Start from an empty dict; never mutate `incoming`.
      2. Match incoming names case-insensitively but preserve the ORIGINAL
         casing of kept headers.  Drop:
         - anything under ``x-locus-`` or the legacy ``x-fi-`` prefix;
         - hop-by-hop headers;
         - managed headers (recomputed below);
         - cookie headers;
         - ``authorization`` / ``x-api-key`` when a managed
           `upstream_api_key` is supplied (the gateway injects its own
           credential; a client credential must not ride along with it).
      3. Keep everything else ONLY if it is in ALLOWED_CLIENT_HEADERS.
         Client `authorization`/`x-api-key` survive only in pass-through
         mode (no managed key), where they ARE the upstream credential.
      4. If a managed key is set, inject it into the header that
         ``auth_scheme`` selects and strip any surviving client credential
         headers.  The scheme is owned by the provider adapter:
         ``bearer`` writes ``Authorization: Bearer <key>``, ``x-api-key``
         writes ``X-Api-Key: <key>``, and ``none`` writes no credential at
         all (a local engine takes no auth header) while still stripping any
         client credential header.
         ``managed_route=True`` marks a route that forbids client-credential
         passthrough: with no managed key the client credentials are
         still stripped (never forwarded), so an absent upstream
         credential cannot leak the caller's gateway credential to an
         external provider. The dispatch layer fails closed before
         serialization; this is defense in depth at the wire boundary.
      5. Always set Content-Length, Accept-Encoding: identity and
         Connection: close.
      6. Apply `extra_headers` FIRST (sanitized: no gateway-prefix or
         protected names), so authentication and transport-owned
         headers always win. Extras can never override
         Authorization, X-Api-Key, Content-Length, Connection,
         Accept-Encoding, Host, or proxy headers.

    ``auth_scheme`` accepts a plain string or any object carrying a
    ``value`` attribute (the provider ``AuthScheme`` enum is a ``str``
    subclass whose ``str()`` is not its value).  An unknown scheme raises
    ``ValueError`` rather than silently falling back to bearer: a provider
    that expects a different credential header must fail loudly, not
    authenticate wrongly.

    The returned dict contains no value from a sensitive header unless it is
    the gateway-owned injected credential (or the deliberate pass-through
    client credential).
    """
    scheme = getattr(auth_scheme, "value", auth_scheme)
    scheme = str(scheme).strip().lower()
    if scheme not in KNOWN_AUTH_SCHEMES:
        raise ValueError(
            "unknown outbound auth scheme %r (expected one of %s)"
            % (auth_scheme, ", ".join(KNOWN_AUTH_SCHEMES))
        )

    # A client credential header is stripped whenever the gateway itself
    # supplies the upstream credential, and always for the none scheme
    # (a local engine takes no credential, so a client supplied one must
    # not ride along).  With no managed key and the default bearer scheme
    # the client credential survives: that is the pass-through mode in
    # which the client credential IS the upstream credential.
    # On a managed route the client credential is always stripped: an
    # absent upstream credential must never forward the caller's gateway
    # credential to an external provider.
    strip_client_credentials = (
        bool(upstream_api_key) or scheme == AUTH_SCHEME_NONE
        or bool(managed_route))

    outbound: Dict[str, str] = {}
    for name, value in incoming.items():
        lowered = name.lower()
        if lowered.startswith(GATEWAY_HEADER_PREFIXES):
            continue
        if lowered in HOP_BY_HOP_HEADERS:
            continue
        if lowered in MANAGED_HEADERS:
            continue
        if lowered in _COOKIE_HEADERS:
            continue
        if lowered == "authorization" and value[:7].lower() == "bearer " \
                and value[7:].lstrip().startswith("locus_"):
            # Locus-issued application keys are never upstream credentials,
            # including on legacy pass-through routes.
            continue
        if lowered in _CLIENT_CREDENTIAL_HEADERS and strip_client_credentials:
            continue
        # Client credentials survive only in pass-through mode, where they
        # ARE the upstream credential; otherwise the allowlist applies.
        if lowered not in _CLIENT_CREDENTIAL_HEADERS and lowered not in ALLOWED_CLIENT_HEADERS:
            continue
        outbound[name] = value

    if strip_client_credentials:
        for name in list(outbound):
            if name.lower() in _CLIENT_CREDENTIAL_HEADERS:
                del outbound[name]
    # Provider extras go first and are sanitized: they may add
    # metadata (Referer, titles) but can never claim authentication,
    # transport-owned, or gateway-control headers. Those are applied
    # after and always win.
    if extra_headers:
        for name, value in extra_headers.items():
            try:
                lowered = str(name).lower()
            except Exception:
                continue
            if lowered.startswith(GATEWAY_HEADER_PREFIXES):
                continue
            if lowered in _PROTECTED_OUTBOUND_HEADERS:
                continue
            outbound[name] = value
    if upstream_api_key and scheme != AUTH_SCHEME_NONE:
        header_name = AUTH_SCHEME_HEADER_NAMES[scheme]
        if scheme == AUTH_SCHEME_BEARER:
            outbound[header_name] = f"Bearer {upstream_api_key}"
        else:
            outbound[header_name] = upstream_api_key

    outbound["Content-Length"] = str(body_length)
    outbound["Accept-Encoding"] = "identity"
    outbound["Connection"] = "close"

    return outbound
