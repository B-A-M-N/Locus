#!/usr/bin/env python3
"""check_outbound_headers — the deny-by-default outbound header allowlist.

Starts a mock upstream and the gateway in authenticated mode and sends a
request carrying EVERY internal/hostile header. Asserts the upstream receives
none of the gateway-control headers, no Proxy-Authorization, no cookies, no
forwarding metadata, and no client-supplied credential — while the gateway's
own MANAGED upstream credential arrives in Authorization and Content-Type /
Host / Content-Length are present.

Repeats the request in pass-through mode (no managed key): there the client's
own Authorization/X-Api-Key ARE forwarded, which is the documented behaviour
(the client's credential IS the upstream credential in that mode).
"""

import os
import sys

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

from verify._harness import (  # noqa: E402
    check,
    http_request,
    pinned_env,
    run_check,
    running_gateway,
    running_upstream,
)

from gateway.config import ClientCredential, GatewayConfig  # noqa: E402

MANAGED_KEY = "managed-upstream-key-9f2a7c"
CLIENT_SECRET = "ci-secret-outbound-01"
REQUEST_BODY = b'{"model":"code-fast","messages":[]}'

#: Every internal/hostile header the client sends, on top of the gateway
#: credential that authenticates it.
HOSTILE_HEADERS = {
    "X-Locus-Gateway-Status-Key": "spoofed-status-secret",
    "X-FI-Gateway-Status-Key": "legacy-spoofed-status-secret",
    "X-Locus-Gateway-Credential": CLIENT_SECRET,
    "X-Locus-Local-Client": "admin",
    "X-Locus-Local-Session": "sess-abcdef123",
    "X-Fi-Served-Model": "spoofed-served-model",
    "Proxy-Authorization": "Basic cHJveHk6cHJveHk=",
    "Cookie": "session=spoofed-cookie-value",
    "X-Forwarded-For": "203.0.113.9",
    "X-Forwarded-Host": "evil.invalid",
    "X-Real-IP": "10.9.9.9",
    "Forwarded": "for=203.0.113.9;host=evil.invalid",
    "X-Custom-Internal": "internal-value",
    "Authorization": "Bearer client-own-token-123456",
    "X-Api-Key": "client-api-key-123456",
}

#: Lowercased header names the upstream must NEVER receive.
FORBIDDEN_UPSTREAM_HEADERS = (
    "x-fi-gateway-status-key",
    "x-fi-gateway-credential",
    "x-fi-local-client",
    "x-fi-local-session",
    "x-fi-served-model",
    "proxy-authorization",
    "cookie",
    "x-forwarded-for",
    "x-forwarded-host",
    "x-real-ip",
    "forwarded",
    "x-custom-internal",
)


def _assert_no_hostile_headers(hit):
    for name in FORBIDDEN_UPSTREAM_HEADERS:
        check(
            name not in hit["headers"],
            f"upstream must not receive {name!r}, got value "
            f"{hit['headers'].get(name)!r}",
        )


def _config(upstream_url, *, allow_legacy_credential_passthrough=False):
    return GatewayConfig(
        upstream=upstream_url,
        client_identity_mode="authenticated",
        client_credentials=(ClientCredential("ci", CLIENT_SECRET),),
        max_retries_small=0,
        retry_base_seconds=0,
        retry_max_seconds=0,
        retry_jitter=0,
        retry_total_seconds=1,
        allow_legacy_credential_passthrough=(
            allow_legacy_credential_passthrough),
    )


def _managed_scenario():
    with pinned_env({"LOCUS_API_KEY": MANAGED_KEY,
                     "LOCUS_FREEINFERENCE_API_KEY": None,
                     "FI_GW_API_KEY": None,
                     "FI_GW_FREEINFERENCE_API_KEY": None}):
        with running_upstream() as upstream:
            with running_gateway(
                    _config(upstream.url),
                    route_credentials={"LOCUS_API_KEY": MANAGED_KEY}) as gateway:
                status, _headers, body = http_request(
                    gateway.url + "/v1/chat/completions",
                    method="POST",
                    body=REQUEST_BODY,
                    headers={"Content-Type": "application/json", **HOSTILE_HEADERS},
                )
            check(
                status == 200,
                f"managed-mode request with a valid credential must reach the "
                f"upstream, got status {status} body {body[:120]!r}",
            )
            hits = upstream.hits.snapshot()
            check(
                len(hits) == 1,
                f"expected exactly one upstream hit, got {len(hits)}",
            )
            if not hits:
                return
            hit = hits[0]
            _assert_no_hostile_headers(hit)
            expected_auth = "Bearer %s" % MANAGED_KEY
            check(
                hit["headers"].get("authorization") == expected_auth,
                f"upstream Authorization must be the gateway's own managed "
                f"credential {expected_auth!r}, got "
                f"{hit['headers'].get('authorization')!r}",
            )
            check(
                hit["headers"].get("content-type") == "application/json",
                f"upstream must receive Content-Type: application/json, got "
                f"{hit['headers'].get('content-type')!r}",
            )
            check(
                hit["headers"].get("host") == "127.0.0.1:%d" % upstream.port,
                f"upstream Host must be the configured upstream "
                f"{'127.0.0.1:%d' % upstream.port!r}, got "
                f"{hit['headers'].get('host')!r}",
            )
            check(
                hit["headers"].get("content-length") == str(len(REQUEST_BODY)),
                f"upstream Content-Length must be {len(REQUEST_BODY)}, got "
                f"{hit['headers'].get('content-length')!r}",
            )
            check(
                hit["body"] == REQUEST_BODY,
                "upstream must receive the request body unchanged",
            )


def _passthrough_scenario():
    with pinned_env({"LOCUS_API_KEY": None,
                     "LOCUS_FREEINFERENCE_API_KEY": None,
                     "FI_GW_API_KEY": None,
                     "FI_GW_FREEINFERENCE_API_KEY": None}):
        with running_upstream() as upstream:
            with running_gateway(
                    _config(upstream.url,
                            allow_legacy_credential_passthrough=True)) as gateway:
                status, _headers, body = http_request(
                    gateway.url + "/v1/chat/completions",
                    method="POST",
                    body=REQUEST_BODY,
                    headers={"Content-Type": "application/json", **HOSTILE_HEADERS},
                )
            check(
                status == 200,
                f"pass-through request with a valid credential must reach the "
                f"upstream, got status {status} body {body[:120]!r}",
            )
            hits = upstream.hits.snapshot()
            check(
                len(hits) == 1,
                f"expected exactly one upstream hit, got {len(hits)}",
            )
            if not hits:
                return
            hit = hits[0]
            _assert_no_hostile_headers(hit)
            check(
                hit["headers"].get("authorization") == "Bearer client-own-token-123456",
                "pass-through mode (no managed key) must forward the client's "
                "own Authorization — it IS the upstream credential — got "
                f"{hit['headers'].get('authorization')!r}",
            )
            check(
                hit["headers"].get("x-api-key") == "client-api-key-123456",
                "pass-through mode must forward the client's X-Api-Key, got "
                f"{hit['headers'].get('x-api-key')!r}",
            )


def scenario():
    _managed_scenario()
    _passthrough_scenario()


if __name__ == "__main__":
    run_check("outbound_headers", scenario)
