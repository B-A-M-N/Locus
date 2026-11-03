#!/usr/bin/env python3
"""check_secret_redaction — upstream secrets never cross the client boundary.

The mock upstream echoes the managed upstream key in a response header AND in
the response body. Asserts:

- the key VALUE is absent from client-visible headers and body; the echoing
  header keeps its NAME and shape ("Bearer [redacted]"); a benign header
  (x-request-id) still arrives; the status code is unchanged;
- a response containing NO secret reaches the client byte-identical;
- the upstream received the REAL credential (redaction is downstream-only);
- the JSONL request log contains neither secret;
- a secret SPLIT across two chunks of the same response is still caught —
  the mock writes the response in two raw socket writes that cut the secret
  in half, exercising the sliding window in gateway/security/secrets.py
  (a naive per-chunk replace would leak it).
"""

import json
import os
import sys
import time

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

MANAGED_KEY = "MANAGED-SUPER-SECRET-KEY-xyz"
CLIENT_SECRET = "ci-secret-redaction-01"
REQUEST_BODY = b'{"model":"code-fast","messages":[]}'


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


def _assert_log_clean(harness, *secrets):
    text = harness.log_text()
    for secret in secrets:
        check(
            secret not in text,
            f"the JSONL request log must not contain the secret starting "
            f"{secret[:8]!r}",
        )


def _echo_responder(hit, handler):
    """401 mock upstream echoing the credential in a header AND the body."""
    auth = hit["headers"].get("authorization", "")
    echoed = auth[len("Bearer "):] if auth.startswith("Bearer ") else auth
    payload = json.dumps({"error": {"message": f"invalid api key: {echoed}"}}).encode(
        "utf-8"
    )
    handler.send_response(401)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("X-Upstream-Authorization", f"Bearer {echoed}")
    handler.send_header("Retry-After", "7")
    handler.send_header("x-request-id", "upstream-echo-123")
    handler.send_header("Content-Length", str(len(payload)))
    handler.end_headers()
    handler.wfile.write(payload)


def _clean_responder(hit, handler):
    """200 mock upstream with NO secret anywhere."""
    payload = b'{"ok":true,"answer":42}'
    handler.send_response(200)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("x-request-id", "clean-req-abc")
    handler.send_header("X-Upstream-Authorization", "Bearer nothing-secret-here")
    handler.send_header("Content-Length", str(len(payload)))
    handler.end_headers()
    handler.wfile.write(payload)


def _split_responder(hit, handler):
    """200 mock upstream whose echoed credential is CUT IN HALF across two
    raw socket writes (chunked, flushed in between)."""
    auth = hit["headers"].get("authorization", "")
    echoed = auth[len("Bearer "):] if auth.startswith("Bearer ") else auth
    split = max(1, len(echoed) // 2)
    part1, part2 = echoed[:split], echoed[split:]
    handler.send_response(200)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Transfer-Encoding", "chunked")
    handler.end_headers()

    def emit(payload):
        handler.wfile.write(f"{len(payload):X}\r\n".encode() + payload + b"\r\n")
        handler.wfile.flush()

    emit(b'{"error": "invalid api key: ' + part1.encode("utf-8"))
    time.sleep(0.25)
    emit(part2.encode("utf-8") + b'"}')
    emit(b"")
    handler.wfile.write(b"0\r\n\r\n")
    handler.wfile.flush()
    return None  # raw mode: response fully written


def _client_post(gateway):
    return http_request(
        gateway.url + "/v1/chat/completions",
        method="POST",
        body=REQUEST_BODY,
        headers={
            "Content-Type": "application/json",
            "X-Locus-Gateway-Credential": CLIENT_SECRET,
        },
    )


def scenario():
    with pinned_env({"LOCUS_API_KEY": MANAGED_KEY,
                     "LOCUS_FREEINFERENCE_API_KEY": None,
                     "FI_GW_API_KEY": None,
                     "FI_GW_FREEINFERENCE_API_KEY": None}):
        # -- hostile echo: header AND body ------------------------------------
        with running_upstream(_echo_responder) as upstream:
            with running_gateway(
                    _config(upstream.url),
                    route_credentials={"LOCUS_API_KEY": MANAGED_KEY}) as gateway:
                status, headers, body = _client_post(gateway)
                check(
                    status == 401,
                    f"the upstream status code must pass through unchanged, got "
                    f"{status}",
                )
                for name, value in headers.items():
                    check(
                        MANAGED_KEY not in value,
                        f"client-visible response header {name!r} must not contain "
                        f"the managed key, got {value!r}",
                    )
                check(
                    headers.get("x-upstream-authorization") == "Bearer [redacted]",
                    f"the echoing header must keep its name and shape "
                    f"'Bearer [redacted]', got "
                    f"{headers.get('x-upstream-authorization')!r}",
                )
                check(
                    headers.get("x-request-id") == "upstream-echo-123",
                    f"a benign header such as x-request-id must still arrive, got "
                    f"{headers.get('x-request-id')!r}",
                )
                check(
                    headers.get("retry-after") == "7",
                    f"benign response headers must keep their values (Retry-After: 7), "
                    f"got {headers.get('retry-after')!r}",
                )
                check(
                    MANAGED_KEY.encode("utf-8") not in body,
                    f"the client-visible body must not contain the managed key, got "
                    f"{body[:200]!r}",
                )
                check(
                    b"invalid api key: [redacted]" in body,
                    f"the body must keep its message shape with the secret redacted, "
                    f"got {body[:200]!r}",
                )
                hits = upstream.hits.snapshot()
                check(len(hits) == 1, f"expected exactly one upstream hit, got {len(hits)}")
                if hits:
                    check(
                        hits[0]["headers"].get("authorization")
                        == f"Bearer {MANAGED_KEY}",
                        f"the upstream must receive the REAL credential "
                        f"(redaction is downstream-only), got "
                        f"{hits[0]['headers'].get('authorization')!r}",
                    )
                _assert_log_clean(gateway, MANAGED_KEY, CLIENT_SECRET)

        # -- clean response: byte-identical ------------------------------------
        with running_upstream(_clean_responder) as upstream:
            with running_gateway(
                    _config(upstream.url),
                    route_credentials={"LOCUS_API_KEY": MANAGED_KEY}) as gateway:
                status, headers, body = _client_post(gateway)
                check(status == 200, f"the clean response must be 200, got {status}")
                check(
                    body == b'{"ok":true,"answer":42}',
                    f"a response containing NO secret must reach the client "
                    f"byte-identical, got {body!r}",
                )
                check(
                    headers.get("x-request-id") == "clean-req-abc",
                    f"the benign x-request-id must arrive unchanged, got "
                    f"{headers.get('x-request-id')!r}",
                )
                check(
                    headers.get("x-upstream-authorization")
                    == "Bearer nothing-secret-here",
                    f"a benign header value must pass through unredacted, got "
                    f"{headers.get('x-upstream-authorization')!r}",
                )
                check(
                    upstream.hit_count() == 1,
                    f"expected exactly one upstream hit, got {upstream.hit_count()}",
                )
                _assert_log_clean(gateway, MANAGED_KEY, CLIENT_SECRET)

        # -- secret split across two stream chunks ------------------------------
        with running_upstream(_split_responder) as upstream:
            with running_gateway(
                    _config(upstream.url),
                    route_credentials={"LOCUS_API_KEY": MANAGED_KEY}) as gateway:
                status, headers, body = _client_post(gateway)
                check(status == 200, f"the split-secret response must be 200, got {status}")
                check(
                    MANAGED_KEY.encode("utf-8") not in body,
                    f"a secret SPLIT across two chunks of the same response must "
                    f"still be redacted (sliding window), got {body[:240]!r}",
                )
                check(
                    b"[redacted]" in body,
                    f"the assembled body must contain the [redacted] marker where "
                    f"the split secret stood, got {body[:240]!r}",
                )
                try:
                    parsed = json.loads(body.decode("utf-8"))
                    framing_ok = "invalid api key: [redacted]" in parsed.get("error", "")
                except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                    framing_ok = False
                    parsed = f"JSON decode failed: {exc}"
                check(
                    framing_ok,
                    f"the chunked framing must stay intact so the client still "
                    f"receives valid JSON, got {parsed!r} / body {body[:240]!r}",
                )
                hits = upstream.hits.snapshot()
                check(len(hits) == 1, f"expected exactly one upstream hit, got {len(hits)}")
                if hits:
                    check(
                        hits[0]["headers"].get("authorization")
                        == f"Bearer {MANAGED_KEY}",
                        f"the upstream must receive the REAL credential even in the "
                        f"split-stream scenario, got "
                        f"{hits[0]['headers'].get('authorization')!r}",
                    )
                _assert_log_clean(gateway, MANAGED_KEY, CLIENT_SECRET)


if __name__ == "__main__":
    run_check("secret_redaction", scenario)
