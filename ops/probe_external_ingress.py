#!/usr/bin/env python3
"""Read-only probe for a private Locus service behind external ingress.

The probe performs only model-catalog GETs and empty-body requests to verify
that internal control/credential paths are blocked at the ingress boundary.
It never sends inference requests or provider secrets.
"""
from __future__ import annotations

import argparse
import os
import sys
import urllib.error
import urllib.request


PUBLIC_PROBES = {
    "/v1/*": "/v1/models",
    "/anthropic/*": "/anthropic/v1/models",
}
INTERNAL_PROBES = (
    ("GET", "/__locus_gateway_status"),
    ("GET", "/__locus_gateway_capacity"),
    ("GET", "/__locus_gateway_health"),
    ("GET", "/__locus_gateway_liveness"),
    ("GET", "/__locus_gateway_readiness"),
    ("GET", "/__locus_gateway_credentials"),
    ("POST", "/__locus_gateway_credentials/create"),
    ("POST", "/__locus_gateway_credentials/rotate"),
    ("POST", "/__locus_gateway_credentials/reconcile"),
    ("GET", "/__locus_gateway_client_keys"),
    ("POST", "/__locus_gateway_client_keys/create"),
    ("POST", "/__locus_gateway_client_keys/rotate"),
    ("POST", "/__locus_gateway_client_keys/revoke"),
    ("POST", "/__locus_gateway_client_keys/retire_rotation"),
    ("POST", "/__locus_gateway_reload"),
    ("POST", "/__locus_gateway_route"),
    ("GET", "/__locus_gateway_batches"),
    ("GET", "/__fi_gateway_status"),
    ("GET", "/__fi_gateway_health"),
    ("GET", "/__fi_gateway_liveness"),
    ("GET", "/__fi_gateway_readiness"),
    ("GET", "/__fi_gateway_credentials"),
    ("POST", "/__fi_gateway_credentials/create"),
    ("POST", "/__fi_gateway_credentials/rotate"),
    ("POST", "/__fi_gateway_reload"),
    ("POST", "/__fi_gateway_route"),
)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, file, code, message, headers, new_url):
        return None


def _status(request: urllib.request.Request, timeout: float) -> int:
    try:
        opener = urllib.request.build_opener(_NoRedirect)
        with opener.open(request, timeout=timeout) as response:
            return int(response.status)
    except urllib.error.HTTPError as exc:
        try:
            return int(exc.code)
        finally:
            exc.close()


def probe(base_url: str, *, public_routes=tuple(PUBLIC_PROBES),
          authorization: str = "", client_key: str = "",
          timeout: float = 5.0) -> tuple[bool, list[dict[str, object]]]:
    base = base_url.rstrip("/")
    if not base.startswith("https://"):
        raise ValueError("external ingress probe requires an HTTPS URL")
    headers = {}
    if authorization:
        headers["Authorization"] = authorization
    if client_key:
        headers["X-API-Key"] = client_key
    evidence = []
    ok = True
    unknown = set(public_routes) - set(PUBLIC_PROBES)
    if unknown or not public_routes:
        raise ValueError("public route list contains an unsupported inference family")
    for family in public_routes:
        path = PUBLIC_PROBES[family]
        request = urllib.request.Request(base + path, headers=headers, method="GET")
        status = _status(request, timeout)
        passed = status == 200
        evidence.append({"kind": "inference_catalog", "route": family,
                         "status": status, "passed": passed})
        ok = ok and passed
        anonymous = urllib.request.Request(base + path, method="GET")
        anonymous_status = _status(anonymous, timeout)
        auth_required = anonymous_status in {401, 403}
        evidence.append({"kind": "inference_auth_required", "route": family,
                         "status": anonymous_status, "passed": auth_required})
        ok = ok and auth_required
    for method, path in INTERNAL_PROBES:
        request = urllib.request.Request(
            base + path, data=b"{}" if method == "POST" else None,
            headers={**headers, "Content-Type": "application/json"}, method=method)
        status = _status(request, timeout)
        passed = status in {403, 404}
        evidence.append({"kind": "internal_block", "method": method,
                         "route": path, "status": status, "passed": passed})
        ok = ok and passed
    return ok, evidence


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base_url", help="HTTPS external ingress origin")
    parser.add_argument(
        "--public-routes", default="/v1/*,/anthropic/*",
        help="comma-separated configured inference route families")
    parser.add_argument("--timeout", type=float, default=5.0)
    args = parser.parse_args()
    try:
        ok, evidence = probe(
            args.base_url,
            public_routes=tuple(
                item.strip() for item in args.public_routes.split(",") if item.strip()),
            authorization=os.environ.get("LOCUS_EXTERNAL_PROBE_AUTHORIZATION", ""),
            client_key=os.environ.get("LOCUS_EXTERNAL_PROBE_CLIENT_KEY", ""),
            timeout=args.timeout,
        )
    except (OSError, ValueError) as exc:
        print(f"external ingress probe failed: {type(exc).__name__}", file=sys.stderr)
        return 2
    for item in evidence:
        print("{kind} {route} status={status} passed={passed}".format(**item))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
