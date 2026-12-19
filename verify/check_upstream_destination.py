#!/usr/bin/env python3
"""check_upstream_destination — upstream destinations are configuration-only.

A request-supplied absolute URL, protocol-relative path or Host header must
not redirect the upstream: the CONFIGURED upstream is the only host
contacted, and hostile destination strings pass through only as opaque
request-body bytes. Absolute-form request targets ("GET http://evil.invalid/x
HTTP/1.1") and protocol-relative origin-form targets ("GET //evil.invalid/x")
are rejected locally with 400 and never forwarded.
"""

import os
import socket
import sys

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

from verify._harness import (  # noqa: E402
    check,
    http_request,
    raw_request_bytes,
    read_request_body,
    run_check,
    running_gateway,
    running_upstream,
)

from gateway.config import ClientCredential, GatewayConfig  # noqa: E402

CLIENT_SECRET = "ci-secret-destination-01"
HOSTILE_BODY = (
    b'{"model":"m1",'
    b'"callback_url":"http://evil.invalid/x",'
    b'"mirror":"//evil.invalid/x"}'
)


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


def _raw_get(gateway, target):
    sock = socket.create_connection(("127.0.0.1", gateway.port), timeout=10.0)
    try:
        sock.sendall(
            raw_request_bytes(
                "GET",
                target,
                {"X-Locus-Gateway-Credential": CLIENT_SECRET},
                host_header=f"127.0.0.1:{gateway.port}",
            )
        )
        return read_request_body(sock, timeout=10.0)
    finally:
        sock.close()


def scenario():
    with running_upstream() as upstream:
        with running_gateway(_config(upstream.url)) as gateway:
            # 1. Body carrying hostile destinations: served by configured upstream.
            status, _headers, resp_body = http_request(
                gateway.url + "/v1/chat/completions",
                method="POST",
                body=HOSTILE_BODY,
                headers={
                    "Content-Type": "application/json",
                    "X-Locus-Gateway-Credential": CLIENT_SECRET,
                },
            )
            check(
                status == 200,
                f"a request carrying hostile destination data must still be "
                f"served by the configured upstream, got {status} "
                f"body {resp_body[:120]!r}",
            )
            hits = upstream.hits.snapshot()
            check(
                len(hits) == 1,
                f"the configured upstream must be the ONLY host contacted "
                f"(expected 1 hit), got {len(hits)} hits",
            )
            if hits:
                hit = hits[0]
                check(
                    hit["headers"].get("host") == "127.0.0.1:%d" % upstream.port,
                    f"the upstream request's Host must be the configured "
                    f"upstream {'127.0.0.1:%d' % upstream.port!r}, got "
                    f"{hit['headers'].get('host')!r}",
                )
                check(
                    b"http://evil.invalid/x" in hit["body"]
                    and b"//evil.invalid/x" in hit["body"],
                    "the hostile destination strings must reach the upstream "
                    "only as opaque request-body bytes",
                )
                check(
                    hit["path"] == "/v1/chat/completions",
                    f"the upstream path must be the unchanged proxy path, got "
                    f"{hit['path']!r}",
                )

            hits_after_first = upstream.hit_count()

            # 2. Hostile Host authority: rejected locally at ingress, never forwarded.
            status_host, _headers, _resp_host = http_request(
                gateway.url + "/v1/chat/completions",
                method="POST",
                body=HOSTILE_BODY,
                headers={
                    "Content-Type": "application/json",
                    "Host": "evil.invalid",
                    "X-Locus-Gateway-Credential": CLIENT_SECRET,
                },
            )
            check(
                status_host in (400, 421),
                f"an unapproved Host header must be rejected at ingress, got {status_host}",
            )
            check(
                upstream.hit_count() == hits_after_first,
                "a rejected Host header must not contact any upstream",
            )

            # 3. Absolute-form request target: rejected locally, never forwarded.
            status, _headers, resp_body = _raw_get(gateway, "http://evil.invalid/x")
            check(
                status == 400,
                f"an absolute-form request target must be rejected with 400, "
                f"got {status}",
            )
            check(
                b"invalid_request_target" in resp_body,
                f"the absolute-form rejection must carry error code "
                f"'invalid_request_target', got {resp_body[:200]!r}",
            )
            check(
                upstream.hit_count() == hits_after_first,
                f"a rejected absolute-form target must not contact any "
                f"upstream (expected {hits_after_first} hits), got "
                f"{upstream.hit_count()}",
            )

            # 3. Protocol-relative origin-form target: rejected locally.
            status, _headers, resp_body = _raw_get(gateway, "//evil.invalid/x")
            check(
                status == 400,
                f"a protocol-relative origin-form target must be rejected with "
                f"400, got {status}",
            )
            check(
                b"invalid_request_target" in resp_body,
                f"the protocol-relative rejection must carry error code "
                f"'invalid_request_target', got {resp_body[:200]!r}",
            )
            check(
                upstream.hit_count() == hits_after_first,
                f"a rejected protocol-relative target must not contact any "
                f"upstream (expected {hits_after_first} hits), got "
                f"{upstream.hit_count()}",
            )


if __name__ == "__main__":
    run_check("upstream_destination", scenario)
