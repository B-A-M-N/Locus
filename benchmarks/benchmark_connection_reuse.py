#!/usr/bin/env python3
"""Compare fresh vs reused direct provider HTTP connections locally.

Run from the repository root with ``python3 benchmarks/benchmark_connection_reuse.py``.
The benchmark sends only tiny loopback GET requests and prints elapsed time,
throughput, and accepted upstream connection count. It is a qualification aid,
not a production load benchmark.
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

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gateway.providers.base import (
    ProviderRequest,
    pin_transport_policy,
    snapshot_transport_policy_from_env,
    unpin_transport_policy,
)
from gateway.providers.openai_compatible import OpenAICompatibleAdapter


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

    def do_GET(self):
        body = b"ok"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        self.wfile.write(body)


class Server(http.server.ThreadingHTTPServer):
    daemon_threads = True


def run_case(adapter, url, requests, reuse):
    before = State.connections
    os.environ["FI_GW_UPSTREAM_CONNECTION_REUSE"] = "1" if reuse else "0"
    token = pin_transport_policy(snapshot_transport_policy_from_env())
    started = time.perf_counter()
    try:
        for index in range(requests):
            execution = adapter.send(ProviderRequest(
                method="GET", url=url,
                headers={"Authorization": "Bearer benchmark-stable-key",
                 "Connection": "close"},
                body=b"",
                connection_scope=("openrouter", "benchmark"),
            ), timeout=3.0)
            stream = execution.response.stream
            if stream is not None:
                try:
                    while stream.read(16_384):
                        pass
                finally:
                    stream.close()
    finally:
        unpin_transport_policy(token)
    elapsed = time.perf_counter() - started
    return {
        "seconds": round(elapsed, 4),
        "requests_per_second": round(requests / elapsed, 2),
        "accepted_connections": State.connections - before,
    }


def run_isolation_case(adapter, url, requests):
    """Alternate two accounts on one origin; each should retain its socket."""
    before = State.connections
    os.environ["FI_GW_UPSTREAM_CONNECTION_REUSE"] = "1"
    token = pin_transport_policy(snapshot_transport_policy_from_env())
    started = time.perf_counter()
    try:
        for index in range(requests):
            account = "jev" if index % 2 == 0 else "general"
            key = "jev-key" if account == "jev" else "general-key"
            execution = adapter.send(ProviderRequest(
                method="GET", url=url,
                headers={"Authorization": "Bearer " + key,
                         "Connection": "close"},
                body=b"",
                connection_scope=("openrouter", account),
            ), timeout=3.0)
            stream = execution.response.stream
            if stream is not None:
                try:
                    while stream.read(16_384):
                        pass
                finally:
                    stream.close()
    finally:
        unpin_transport_policy(token)
    elapsed = time.perf_counter() - started
    return {
        "seconds": round(elapsed, 4),
        "requests_per_second": round(requests / elapsed, 2),
        "identities": 2,
        "accepted_connections": State.connections - before,
    }


def main():
    requests = 200
    os.environ["FI_GW_ALLOW_LOOPBACK_HTTP"] = "1"
    server = Server(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    adapter = OpenAICompatibleAdapter()
    url = "http://127.0.0.1:%d/models" % server.server_port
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
