#!/usr/bin/env python3
"""check_auth_before_body — authenticate BEFORE uploading the request body.

Opens a RAW socket to the gateway, sends ONLY the request headers for a
64 MiB body (Content-Length: 67108864), no body bytes and no gateway
credential. Asserts the gateway answers 401 within a short timeout — it did
not wait for or buffer the body — and that the mock upstream received zero
requests.

Also asserts an invalid credential yields 401 with zero upstream contact,
and that a VALID credential with a body DOES reach the upstream (200), so the
check cannot pass vacuously.
"""

import os
import socket
import sys
import time

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

from verify._harness import (  # noqa: E402
    check,
    http_request,
    read_request_body,
    run_check,
    running_gateway,
    running_upstream,
)

from gateway.config import ClientCredential, GatewayConfig  # noqa: E402

CLIENT_SECRET = "ci-secret-authbody-001"
SMALL_BODY = b'{"model":"code-fast","messages":[]}'
HUGE_LENGTH = 64 * 1024 * 1024


def _config(upstream_url):
    return GatewayConfig(
        upstream=upstream_url,
        client_identity_mode="authenticated",
        client_credentials=(ClientCredential("ci", CLIENT_SECRET),),
        max_retries_small=0,
        retry_base_seconds=0,
        retry_max_seconds=0,
        retry_jitter=0,
        retry_total_seconds=1,
    )


def _headers_only_response(gateway):
    """Send only request headers for a 64 MiB body; read the response.

    Returns (status, body, elapsed_seconds, timed_out).
    """
    sock = socket.create_connection(("127.0.0.1", gateway.port), timeout=10.0)
    try:
        request = (
            "POST /v1/chat/completions HTTP/1.1\r\n"
            "Host: 127.0.0.1:%d\r\n"
            "Content-Type: application/json\r\n"
            "Content-Length: %d\r\n"
            "\r\n" % (gateway.port, HUGE_LENGTH)
        ).encode("latin-1")
        started = time.monotonic()
        sock.sendall(request)
        try:
            status, _headers, body = read_request_body(sock, timeout=10.0)
            return status, body, time.monotonic() - started, False
        except (socket.timeout, TimeoutError) as exc:
            return 0, b"", time.monotonic() - started, True
    finally:
        sock.close()


def scenario():
    with running_upstream() as upstream:
        with running_gateway(_config(upstream.url)) as gateway:
            status, body, elapsed, timed_out = _headers_only_response(gateway)
            check(
                not timed_out,
                f"gateway must answer a credential-less headers-only request "
                f"within 10s; it waited {elapsed:.2f}s without answering "
                f"(it waited for the {HUGE_LENGTH}-byte body)",
            )
            check(
                status == 401,
                f"headers-only request with NO gateway credential must be "
                f"answered 401 BEFORE the body is read, got {status} "
                f"body {body[:160]!r}",
            )
            check(
                b"gateway_authentication_required" in body,
                f"the 401 body must carry error code "
                f"'gateway_authentication_required', got {body[:200]!r}",
            )
            check(
                upstream.hit_count() == 0,
                f"an unauthenticated request must not reach the upstream "
                f"(expected 0 hits), got {upstream.hit_count()}",
            )

            status, _headers, body = http_request(
                gateway.url + "/v1/chat/completions",
                method="POST",
                body=SMALL_BODY,
                headers={
                    "Content-Type": "application/json",
                    "X-Locus-Gateway-Credential": "wrong-secret",
                },
            )
            check(
                status == 401,
                f"an INVALID gateway credential must yield 401, got {status}",
            )
            check(
                b"gateway_authentication_required" in body,
                f"the invalid-credential 401 body must carry the error code, "
                f"got {body[:200]!r}",
            )
            check(
                upstream.hit_count() == 0,
                f"an invalid credential must not reach the upstream "
                f"(expected 0 hits), got {upstream.hit_count()}",
            )

            status, _headers, body = http_request(
                gateway.url + "/v1/chat/completions",
                method="POST",
                body=SMALL_BODY,
                headers={
                    "Content-Type": "application/json",
                    "X-Locus-Gateway-Credential": CLIENT_SECRET,
                },
            )
            check(
                status == 200,
                f"a VALID credential with a body must reach the upstream "
                f"(guards against a vacuous check), got {status} "
                f"body {body[:120]!r}",
            )
            hits = upstream.hits.snapshot()
            check(
                len(hits) == 1,
                f"expected exactly one upstream hit for the valid request, "
                f"got {len(hits)}",
            )
            if hits:
                check(
                    hits[0]["body"] == SMALL_BODY,
                    "the upstream must receive the valid request's body",
                )


if __name__ == "__main__":
    run_check("auth_before_body", scenario)
