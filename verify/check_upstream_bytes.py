#!/usr/bin/env python3
"""check_upstream_bytes — upstream and downstream byte accounting is separate.

Both scenarios assert the CURRENT behaviour of the live gateway: the
upstream byte counter is independent of the downstream byte counter, and
``log_entry.upstream_bytes`` is assigned from that upstream counter
(never aliased to ``downstream_bytes``).

Scenario A (non-idempotent POST receives 429): the upstream answers once with
a 500-byte body. The gateway must not replay this inference request based on
status alone. Asserts:

- the gateway reports the retry refusal as an uncertain upstream outcome;
- exactly one physical dispatch reaches the mock provider;
- the log entry accounts for the response body from that dispatch;
- ``upstream_bytes`` is NOT equal to ``downstream_bytes`` (they measure
  different directions);
- the per-attempt diagnostic records the 429 response and its body bytes.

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
CHUNK1 = b'{"delta":"first"}'
CHUNK2 = b'{"delta":"second"}'


def _config(upstream_url):
    return GatewayConfig(
        upstream=upstream_url,
        client_identity_mode="authenticated",
        client_credentials=(ClientCredential("ci", CLIENT_SECRET),),
        # The inference adapter declares replay unsupported; a 429 response
        # does not prove that the provider did not execute the POST.
        max_retries_small=2,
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
            "X-Locus-Gateway-Credential": CLIENT_SECRET,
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
    """One 429 response with a body, so retries would be visible as hits."""
    return (429, {"Content-Type": "application/json", "Retry-After": "0"}, B429)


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
    """A 429 does not authorize replay of a billable inference POST."""
    with running_upstream(_retry_responder) as upstream:
        with running_gateway(_config(upstream.url)) as gateway:
            status, _headers, body = _client_post(gateway)
            check(
                status == 504,
                f"the uncertain 429 request must fail closed with 504, got "
                f"{status} body {body[:160]!r}",
            )
            check(
                upstream.hit_count() == 1,
                f"expected exactly 1 physical upstream attempt for non-idempotent POST, "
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
        check(isinstance(upstream_bytes, int) and upstream_bytes >= len(B429),
              f"upstream_bytes must include the 429 body (>= {len(B429)}), "
              f"got {upstream_bytes!r}")
        check(
            upstream_bytes != downstream_bytes,
            f"upstream_bytes ({upstream_bytes!r}) must differ from "
            f"downstream_bytes ({downstream_bytes!r}): the two directions saw "
            f"different payloads (the 429 body is not delivered as a success)",
        )
        attempts = entry.get("physical_attempts") or []
        check(entry.get("physical_attempt_count") == 1,
              "the completed request must report exactly one physical attempt")
        check(entry.get("upstream_status") == 429,
              f"the final upstream response status must be 429, got "
              f"{entry.get('upstream_status')!r}")
        check(
            bool(attempts) and attempts[0].get("upstream_bytes", 0) >= len(B429),
            f"physical_attempts[0]['upstream_bytes'] must reflect the "
            f"429 body (>= {len(B429)}), got "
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
                f"Host: 127.0.0.1:{gateway.port}\r\n"
                "Content-Type: application/json\r\n"
                "X-Locus-Gateway-Credential: %s\r\n"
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
