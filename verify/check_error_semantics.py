#!/usr/bin/env python3
"""check_error_semantics — explicit, exact HTTP status codes and error codes.

- missing credential  -> 401, error code gateway_authentication_required
- invalid credential  -> 401, error code gateway_authentication_required
- authenticated but denied -> 403, error code gateway_forbidden
- quota exceeded      -> 429, error code gateway_client_quota_exceeded

Asserts the exact numeric status and the JSON error code where one exists.
"""

import json
import os
import sys

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

from verify._harness import (  # noqa: E402
    check,
    http_request,
    run_check,
    running_gateway,
    running_upstream,
)

from gateway.config import ClientCredential, GatewayConfig  # noqa: E402

GRANTS = {
    "restricted": ("traffic:use", "model:code-fast"),
    "quota": ("traffic:use",),
}
SECRETS = {name: "error-secret-%s-001" % name for name in GRANTS}
QUOTAS = {"quota": {"max_requests_per_minute": 1}}
BODY = b'{"model":"code-fast","messages":[]}'
BODY_OTHER = b'{"model":"other-model","messages":[]}'


def _config(upstream_url):
    return GatewayConfig(
        upstream=upstream_url,
        client_identity_mode="authenticated",
        client_credentials=tuple(
            ClientCredential(name, SECRETS[name]) for name in GRANTS
        ),
        client_permissions=dict(GRANTS),
        client_quotas=dict(QUOTAS),
        max_retries_small=0,
        retry_base_seconds=0,
        retry_max_seconds=0,
        retry_jitter=0,
        retry_total_seconds=1,
    )


def _json_error_code(body):
    try:
        payload = json.loads(body.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        return None, f"body is not JSON ({exc}): {body[:160]!r}"
    error = payload.get("error")
    if not isinstance(error, dict):
        return None, f"body carries no JSON 'error' object: {body[:160]!r}"
    return error.get("code"), None


def scenario():
    with running_upstream() as upstream:
        with running_gateway(_config(upstream.url)) as gateway:
            url = gateway.url + "/v1/chat/completions"

            # missing credential
            status, _headers, body = http_request(
                url,
                method="POST",
                body=BODY,
                headers={"Content-Type": "application/json"},
            )
            code, parse_error = _json_error_code(body)
            check(
                status == 401,
                f"missing credential must yield exactly 401, got {status}",
            )
            check(
                code == "gateway_authentication_required",
                f"missing-credential error code must be "
                f"'gateway_authentication_required', got {code!r} "
                f"({parse_error or body[:160]!r})",
            )

            # invalid credential
            status, _headers, body = http_request(
                url,
                method="POST",
                body=BODY,
                headers={
                    "Content-Type": "application/json",
                    "X-Locus-Gateway-Credential": "not-the-secret",
                },
            )
            code, parse_error = _json_error_code(body)
            check(
                status == 401,
                f"invalid credential must yield exactly 401, got {status}",
            )
            check(
                code == "gateway_authentication_required",
                f"invalid-credential error code must be "
                f"'gateway_authentication_required', got {code!r} "
                f"({parse_error or body[:160]!r})",
            )

            # authenticated but denied (model scope)
            status, _headers, body = http_request(
                url,
                method="POST",
                body=BODY_OTHER,
                headers={
                    "Content-Type": "application/json",
                    "X-Locus-Gateway-Credential": SECRETS["restricted"],
                },
            )
            code, parse_error = _json_error_code(body)
            check(
                status == 403,
                f"authenticated-but-denied must yield exactly 403, got {status}",
            )
            check(
                code == "gateway_forbidden",
                f"denial error code must be 'gateway_forbidden', got {code!r} "
                f"({parse_error or body[:160]!r})",
            )

            # quota exceeded: limit 1 request/minute for the "quota" client
            status, _headers, body = http_request(
                url,
                method="POST",
                body=BODY,
                headers={
                    "Content-Type": "application/json",
                    "X-Locus-Gateway-Credential": SECRETS["quota"],
                },
            )
            check(
                status == 200,
                f"the quota client's FIRST request must succeed, got {status} "
                f"body {body[:120]!r}",
            )
            hits_after_first = upstream.hit_count()
            status, _headers, body = http_request(
                url,
                method="POST",
                body=BODY,
                headers={
                    "Content-Type": "application/json",
                    "X-Locus-Gateway-Credential": SECRETS["quota"],
                },
            )
            code, parse_error = _json_error_code(body)
            check(
                status == 429,
                f"quota exceeded must yield exactly 429, got {status} "
                f"body {body[:160]!r}",
            )
            check(
                code == "gateway_client_quota_exceeded",
                f"quota error code must be 'gateway_client_quota_exceeded', "
                f"got {code!r} ({parse_error or body[:160]!r})",
            )
            check(
                upstream.hit_count() == hits_after_first,
                f"a quota-rejected request must not reach the upstream "
                f"(expected {hits_after_first} hits), got "
                f"{upstream.hit_count()}",
            )


if __name__ == "__main__":
    run_check("error_semantics", scenario)
