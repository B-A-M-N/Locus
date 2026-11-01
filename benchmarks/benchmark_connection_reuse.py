#!/usr/bin/env python3
"""Compare fresh vs reused FreeInference streaming POSTs locally.

Run from the repository root with ``python3 benchmarks/benchmark_connection_reuse.py``.
The benchmark uses the production FreeInference adapter against a local HTTP/1.1
SSE fixture. It measures first byte, total request time, and accepted
connections; it is a transport qualification, not a real-FI latency claim.
"""
from __future__ import annotations

import http.server
import json
import os
from pathlib import Path
import socket
import sys
import threading
import time
import statistics

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gateway.providers.base import (
    ProviderRequest,
    pin_transport_policy,
    snapshot_transport_policy_from_env,
    unpin_transport_policy,
)
from gateway.providers.base import (
    CanonicalRequest, ProviderCredential, ProviderTarget,
)
from gateway.providers.freeinference import FreeInferenceAdapter


class State:
    connections = 0
    lock = threading.Lock()


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        super().setup()
        # Avoid benchmarking the mock server's own Nagle delay between its
        # separately flushed headers and body as if it were gateway cost.
        self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        with State.lock:
            State.connections += 1

    def log_message(self, *_args):
        pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        self.rfile.read(length)
        body = (
            b'data: {"choices":[{"delta":{"content":"one"}}]}\n\n'
            b'data: {"choices":[{"delta":{"content":" two"}}]}\n\n'
            b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
            b'data: [DONE]\n\n'
        )
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        self.wfile.write(body[:47])
        self.wfile.flush()
        self.wfile.write(body[47:104])
        self.wfile.flush()
        self.wfile.write(body[104:])
        self.wfile.flush()


class Server(http.server.ThreadingHTTPServer):
    daemon_threads = True


def run_case(adapter, url, requests, reuse):
    before = State.connections
    pool_before = adapter_pool_stats()
    os.environ["LOCUS_UPSTREAM_CONNECTION_REUSE"] = "1" if reuse else "0"
    token = pin_transport_policy(snapshot_transport_policy_from_env())
    latencies = []
    first_bytes = []
    completed = 0
    batch_started = time.perf_counter()
    try:
        for index in range(requests):
            provider_request = adapter.build_request(
                CanonicalRequest(
                    endpoint="chat", model="benchmark-model", stream=True,
                    payload={
                        "model": "benchmark-model",
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": True,
                    },
                ),
                ProviderTarget(
                    base_url=url, provider="freeinference",
                    account="benchmark"),
                ProviderCredential(
                    secret="benchmark-key", provider="freeinference",
                    account="benchmark"),
            )
            provider_request = ProviderRequest(
                provider_request.method, provider_request.url,
                provider_request.headers, provider_request.body,
                connection_scope=("freeinference", "benchmark"),
            )
            started = time.perf_counter()
            execution = adapter.send(provider_request, timeout=3.0)
            stream = execution.response.stream
            first = None
            complete_body = bytearray()
            try:
                if stream is not None:
                    while True:
                        chunk = stream.read(1024)
                        if not chunk:
                            break
                        if first is None:
                            first = time.perf_counter()
                        complete_body.extend(chunk)
            finally:
                if stream is not None:
                    stream.close()
            ended = time.perf_counter()
            latencies.append((ended - started) * 1000)
            if first is not None:
                first_bytes.append((first - started) * 1000)
            if b"data: [DONE]" in complete_body:
                completed += 1
    finally:
        unpin_transport_policy(token)
    pool_after = adapter_pool_stats()
    elapsed = time.perf_counter() - batch_started
    return {
        "requests": requests,
        "completed": completed,
        "incomplete": requests - completed,
        "requests_per_second": round(completed / elapsed, 2),
        "elapsed_seconds": round(elapsed, 4),
        "total_latency_ms_p50": round(statistics.median(latencies), 3),
        "total_latency_ms_p95": round(percentile(latencies, 0.95), 3),
        "first_byte_ms_p50": round(statistics.median(first_bytes), 3),
        "first_byte_ms_p95": round(percentile(first_bytes, 0.95), 3),
        "accepted_connections": State.connections - before,
        "pool_delta": pool_delta(pool_before, pool_after),
    }


def percentile(values, p):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int((len(ordered) - 1) * p))]


def adapter_pool_stats():
    from gateway.providers.connection_pool import _DIRECT_CONNECTION_POOL

    return _DIRECT_CONNECTION_POOL.stats()


def pool_delta(before, after):
    return {
        key: after[key] - before[key]
        for key in ("connections_created", "connections_reused")
    }


def run_isolation_case(adapter, url, requests):
    """Alternate two accounts on one origin; each should retain its socket."""
    before = State.connections
    pool_before = adapter_pool_stats()
    os.environ["LOCUS_UPSTREAM_CONNECTION_REUSE"] = "1"
    token = pin_transport_policy(snapshot_transport_policy_from_env())
    latencies = []
    first_bytes = []
    completed = 0
    batch_started = time.perf_counter()
    try:
        for index in range(requests):
            account = "jev" if index % 2 == 0 else "general"
            key = "jev-key" if account == "jev" else "general-key"
            provider_request = adapter.build_request(
                CanonicalRequest(
                    endpoint="chat", model="benchmark-model", stream=True,
                    payload={
                        "model": "benchmark-model",
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": True,
                    },
                ),
                ProviderTarget(
                    base_url=url, provider="freeinference", account=account),
                ProviderCredential(
                    secret=key, provider="freeinference", account=account),
            )
            provider_request = ProviderRequest(
                provider_request.method, provider_request.url,
                provider_request.headers, provider_request.body,
                connection_scope=("freeinference", account),
            )
            started = time.perf_counter()
            execution = adapter.send(provider_request, timeout=3.0)
            stream = execution.response.stream
            first = None
            body = bytearray()
            if stream is not None:
                try:
                    while True:
                        chunk = stream.read(1024)
                        if not chunk:
                            break
                        if first is None:
                            first = time.perf_counter()
                        body.extend(chunk)
                finally:
                    stream.close()
            ended = time.perf_counter()
            latencies.append((ended - started) * 1000)
            if first is not None:
                first_bytes.append((first - started) * 1000)
            if b"data: [DONE]" in body:
                completed += 1
    finally:
        unpin_transport_policy(token)
    pool_after = adapter_pool_stats()
    elapsed = time.perf_counter() - batch_started
    return {
        "requests": requests,
        "completed": completed,
        "incomplete": requests - completed,
        "requests_per_second": round(completed / elapsed, 2),
        "elapsed_seconds": round(elapsed, 4),
        "total_latency_ms_p50": round(statistics.median(latencies), 3),
        "total_latency_ms_p95": round(percentile(latencies, 0.95), 3),
        "first_byte_ms_p50": round(statistics.median(first_bytes), 3),
        "first_byte_ms_p95": round(percentile(first_bytes, 0.95), 3),
        "identities": 2,
        "accepted_connections": State.connections - before,
        "pool_delta": pool_delta(pool_before, pool_after),
    }


def main():
    requests = 200
    os.environ["LOCUS_ALLOW_LOOPBACK_HTTP"] = "1"
    server = Server(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    adapter = FreeInferenceAdapter()
    url = "http://127.0.0.1:%d" % server.server_port
    try:
        result = {
            "requests": requests,
            "fresh_connections": run_case(adapter, url, requests, reuse=False),
            "connection_reuse": run_case(adapter, url, requests, reuse=True),
            "connection_isolation": run_isolation_case(
                adapter, url, requests),
        }
        print(json.dumps(result, indent=2, sort_keys=True))
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


if __name__ == "__main__":
    main()
