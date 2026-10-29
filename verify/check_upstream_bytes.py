#!/usr/bin/env python3
"""check_upstream_bytes — upstream and downstream byte accounting is separate.

Both scenarios assert the CURRENT behaviour of the live gateway: the
upstream byte counter is independent of the downstream byte counter, and
``log_entry.upstream_bytes`` is assigned from that upstream counter
(never aliased to ``downstream_bytes``).

Scenario A (429-then-200 retry): the upstream answers 429 with a 500-byte
body, then 200 with a different body. Asserts:

- the log entry's ``upstream_bytes`` accounts for BOTH physical upstream
  responses (>= len(B429) + len(B200));
- ``upstream_bytes`` is NOT equal to ``downstream_bytes`` (they measure
  different directions and different attempts);
- the per-attempt diagnostic ``physical_attempts[0]["upstream_bytes"]``
  reflects the first (429) attempt's body alone (>= 500);
- the attempt log records the 429 as one of the physical attempts.

Scenario B (mid-stream client disconnect): the upstream streams two chunks;
the client disconnects after the first. Asserts:

- the log entry records ``cancellation_cause == "client_disconnected"``;
- ``downstream_bytes >= len(CHUNK1)`` (the first chunk reached the client);
- ``upstream_bytes >= len(CHUNK1)`` (the gateway consumed at least the first
  chunk from the upstream);
- exactly one upstream hit (no retry after a client disconnect).
"""

import json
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
    run_check,
    running_gateway,
    running_upstream,
)

from gateway.config import ClientCredential, GatewayConfig  # noqa: E402

CLIENT_SECRET = "ci-secret-upstream-bytes-01"
REQUEST_BODY = b'{"model":"code-fast","messages":[]}'
B429 = b"r" * 500
B200 = b'{"ok":true,"after":"retry"}'
CHUNK1 = b'{"delta":"first"}'
CHUNK2 = b'{"delta":"second"}'


def _config(upstream_url):
    return GatewayConfig(
        upstream=upstream_url,
        client_identity_mode="authenticated",
        client_credentials=(ClientCredential("ci", CLIENT_SECRET),),
        # Fast, deterministic retry: exactly one 429-triggered retry.
        max_retries_small=2,
        retry_base_seconds=0.05,
        retry_max_seconds=1.0,
        retry_jitter=0,
        retry_total_seconds=30,
        cooldown_base_seconds=0.2,
        cooldown_jitter=0.0,
    )


def _client_post(gateway):
    return http_request(
        gateway.url + "/v1/chat/completions",
        method="POST",
        body=REQUEST_BODY,
        headers={
            "Content-Type": "application/json",
            "X-FI-Gateway-Credential": CLIENT_SECRET,
        },
    )


def _find_entry(harness):
    """Return the last completed request log entry.

    The entry is written when the request completes, which can lag the
    client response, so wait for the log to settle instead of reading
    it once.
    """
    entries = harness.wait_for_log_entries(count=1)
    return entries[-1] if entries else None


def _retry_responder(hit, handler):
    """429 (500-byte body) on the first hit, 200 on the second."""
    if hit["index"] == 0:
        return (429, {"Content-Type": "application/json", "Retry-After": "0"}, B429)
    return (200, {"Content-Type": "application/json"}, B200)


def _slow_chunked_responder(hit, handler):
    """Stream two chunks with a pause; the client is gone after chunk 1."""
    handler.send_response(200)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Transfer-Encoding", "chunked")
    handler.end_headers()

    def emit(payload):
        handler.wfile.write(f"{len(payload):X}\r\n".encode() + payload + b"\r\n")
        handler.wfile.flush()

    emit(CHUNK1)
    time.sleep(1.0)
    emit(CHUNK2)
    handler.wfile.write(b"0\r\n\r\n")
    handler.wfile.flush()
    return None  # raw mode: response fully written


def scenario_a():
    """429-then-200: upstream_bytes must cover both upstream responses."""
    with running_upstream(_retry_responder) as upstream:
        with running_gateway(_config(upstream.url)) as gateway:
            status, _headers, body = _client_post(gateway)
            check(
                status == 200,
                f"the retried request must ultimately succeed with 200, got "
                f"{status} body {body[:160]!r}",
            )
            check(
                upstream.hit_count() == 2,
                f"expected exactly 2 physical upstream attempts (429 then 200), "
                f"got {upstream.hit_count()}",
            )
            entry = _find_entry(gateway)
            check(
                entry is not None,
                "a completed request log entry must exist",
            )
            if entry is None:
                return
        upstream_bytes = entry.get("upstream_bytes")
        downstream_bytes = entry.get("downstream_bytes")
        check(
            isinstance(upstream_bytes, int) and upstream_bytes >= len(B429) + len(B200),
            f"upstream_bytes must account for BOTH upstream response bodies "
            f"(>= {len(B429) + len(B200)}), got {upstream_bytes!r}",
        )
        check(
            upstream_bytes != downstream_bytes,
            f"upstream_bytes ({upstream_bytes!r}) must differ from "
            f"downstream_bytes ({downstream_bytes!r}): the two directions saw "
            f"different payloads (500-byte 429 + 200 vs the final body only)",
        )
        attempts = entry.get("physical_attempts") or []
        check(
            bool(attempts) and attempts[0].get("upstream_bytes", 0) >= len(B429),
            f"physical_attempts[0]['upstream_bytes'] must reflect the first "
            f"(429) attempt's body (>= {len(B429)}), got "
            f"{attempts[0].get('upstream_bytes')!r}" if attempts else
            "physical_attempts must be present in the log entry",
        )
        check(
            any(a.get("upstream_status") == 429 for a in attempts),
            f"the attempt log must record the 429, got attempts: "
            f"{[(a.get('upstream_status')) for a in attempts]}",
        )


def _disconnecting_client(gateway):
    """Send the POST, read ONLY the first chunk, then hard-close the socket."""
    sock = socket.create_connection(("127.0.0.1", gateway.port), timeout=10.0)
    try:
        sock.sendall(
            (
                "POST /v1/chat/completions HTTP/1.1\r\n"
                "Host: 127.0.0.1\r\n"
                "Content-Type: application/json\r\n"
                "X-FI-Gateway-Credential: %s\r\n"
                "Content-Length: %d\r\n\r\n" % (CLIENT_SECRET, len(REQUEST_BODY))
            ).encode("latin-1")
            + REQUEST_BODY
        )
        sock.settimeout(5.0)
        buffer = b""
        # Read until the first chunk's payload has actually arrived, then
        # disconnect mid-stream.
        deadline = time.time() + 5.0
        while time.time() < deadline and CHUNK1 not in buffer:
            try:
                part = sock.recv(65536)
            except socket.timeout:
                break
            if not part:
                break
            buffer += part
        first = buffer
        # Hard close: RST so the gateway notices the disconnect promptly.
        sock.setsockopt(
            socket.SOL_SOCKET, socket.SO_LINGER,
            __import__("struct").pack("ii", 1, 0),
        )
        return first
    finally:
        sock.close()


def scenario_b():
    """Mid-stream disconnect: cancellation recorded, counters per direction."""
    with running_upstream(_slow_chunked_responder) as upstream:
        with running_gateway(_config(upstream.url)) as gateway:
            first = _disconnecting_client(gateway)
            # Give the gateway a moment to detect the disconnect and log.
            deadline = time.time() + 10.0
            entry = None
            while time.time() < deadline:
                entry = _find_entry(gateway)
                if entry is not None:
                    break
                time.sleep(0.1)
            check(
                first and CHUNK1 in first,
                f"the first chunk must reach the client before disconnect, got "
                f"{first[:120]!r}",
            )
            check(
                entry is not None,
                "the disconnected request must still be logged",
            )
            if entry is None:
                return
            check(
                entry.get("cancellation_cause") == "client_disconnected",
                f"cancellation_cause must be 'client_disconnected', got "
                f"{entry.get('cancellation_cause')!r}",
            )
            check(
                entry.get("downstream_bytes", 0) >= len(CHUNK1),
                f"downstream_bytes must be at least the first chunk "
                f"({len(CHUNK1)}), got {entry.get('downstream_bytes')!r}",
            )
            check(
                entry.get("upstream_bytes", 0) >= len(CHUNK1),
                f"upstream_bytes must reflect the bytes the gateway consumed "
                f"from the upstream (>= {len(CHUNK1)}), got "
                f"{entry.get('upstream_bytes')!r}",
            )
            check(
                upstream.hit_count() == 1,
                f"a client disconnect must not trigger a retry: exactly 1 "
                f"upstream hit expected, got {upstream.hit_count()}",
            )


def scenario():
    scenario_a()
    scenario_b()


if __name__ == "__main__":
    run_check("upstream_bytes", scenario)
