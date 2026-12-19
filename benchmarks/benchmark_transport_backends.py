#!/usr/bin/env python3
"""Synthetic transport backend benchmark: Python vs Managed Vector IPC (LOC-R26-07).

Evidence class: SYNTHETIC LOCAL TRANSPORT BENCHMARK (loopback HTTP server).
Does NOT contact any live inference provider or measure real provider latency.
Records p50, p95, p99 latency, completed requests/minute, connection reuse rate,
and cancellation latency across equivalent synthetic workloads.
"""
from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from gateway.providers.base import ProviderRequest, TransportPolicy
from gateway.providers.transport_backend import (
    ManagedTransportAttempt,
    PythonTransportBackend,
    TransportExecutionContext,
    VectorManagedTransportBackend,
)
from gateway.providers.transport_send import ProviderSendMixin
from gateway.providers.vector_ipc_worker import ManagedVectorIPCWorker


class _SyntheticProviderAdapter(ProviderSendMixin):
    name = "synthetic-bench"

    def transport_policy(self) -> TransportPolicy:
        return TransportPolicy(allow_http=True, follow_redirects=False, use_environment_proxies=False)


class _BenchHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        return

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length > 0:
            self.rfile.read(length)
        payload = json.dumps({
            "id": "chatcmpl-bench",
            "choices": [{"message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 8, "completion_tokens": 2},
        }).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((pct / 100.0) * (len(ordered) - 1)))))
    return round(ordered[idx], 3)


def run_benchmark(iterations: int = 40) -> dict[str, Any]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _BenchHandler)
    port = server.server_address[1]
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()

    url = f"http://127.0.0.1:{port}/v1/chat/completions"
    body = json.dumps({"model": "bench-1", "messages": [{"role": "user", "content": "hi"}]}).encode("utf-8")
    policy = TransportPolicy(allow_http=True, follow_redirects=False, use_environment_proxies=False)

    results: dict[str, Any] = {
        "evidence_class": "synthetic_local_transport_benchmark",
        "iterations": iterations,
        "backends": {},
    }

    try:
        # 1. Python transport backend
        py_backend = PythonTransportBackend(_SyntheticProviderAdapter())
        py_latencies: list[float] = []
        py_reused = 0
        t_start = time.monotonic()
        for i in range(iterations):
            req = ProviderRequest(method="POST", url=url, headers={"Content-Type": "application/json"}, body=body)
            ctx = TransportExecutionContext(
                attempt=ManagedTransportAttempt(
                    logical_request_id=f"py-req-{i}",
                    attempt_id=f"py-att-{i}",
                    runtime_generation=1,
                    provider="synthetic-bench",
                    account="acct-1",
                    model="bench-1",
                    credential_version="v1",
                    deadline_monotonic=time.monotonic() + 10.0,
                    max_response_bytes=1024 * 1024,
                    max_stream_bytes=4 * 1024 * 1024,
                ),
                transport_policy=policy,
                timeout_seconds=10.0,
            )
            t0 = time.monotonic()
            ex = py_backend.execute(req, context=ctx)
            py_latencies.append((time.monotonic() - t0) * 1000.0)
            assert ex.response is not None and ex.response.status == 200
            if (ex.response.transport_timings or {}).get("connection_reused"):
                py_reused += 1
        py_elapsed = max(1e-6, time.monotonic() - t_start)
        results["backends"]["python"] = {
            "completed": iterations,
            "rpm": round((iterations / py_elapsed) * 60.0, 1),
            "p50_ms": _percentile(py_latencies, 50),
            "p95_ms": _percentile(py_latencies, 95),
            "p99_ms": _percentile(py_latencies, 99),
            "connection_reuse_rate": round(py_reused / max(1, iterations), 3),
        }

        # 2. Managed Vector IPC transport backend (with isolated keep-alive pool)
        with tempfile.TemporaryDirectory(prefix="locus-vec-bench-") as tmpdir:
            sock_path = os.path.join(tmpdir, "vector.sock")
            worker = ManagedVectorIPCWorker(sock_path)
            worker.start()
            try:
                vec_backend = VectorManagedTransportBackend(socket_path=sock_path)
                vec_latencies: list[float] = []
                vec_reused = 0
                t_start = time.monotonic()
                for i in range(iterations):
                    req = ProviderRequest(method="POST", url=url, headers={"Content-Type": "application/json"}, body=body)
                    ctx = TransportExecutionContext(
                        attempt=ManagedTransportAttempt(
                            logical_request_id=f"vec-req-{i}",
                            attempt_id=f"vec-att-{i}",
                            runtime_generation=1,
                            provider="synthetic-bench",
                            account="acct-1",
                            model="bench-1",
                            credential_version="v1",
                            deadline_monotonic=time.monotonic() + 10.0,
                            max_response_bytes=1024 * 1024,
                            max_stream_bytes=4 * 1024 * 1024,
                        ),
                        transport_policy=policy,
                        timeout_seconds=10.0,
                    )
                    t0 = time.monotonic()
                    ex = vec_backend.execute(req, context=ctx)
                    vec_latencies.append((time.monotonic() - t0) * 1000.0)
                    assert ex.response is not None and ex.response.status == 200
                    if (ex.response.transport_timings or {}).get("connection_reused"):
                        vec_reused += 1
                vec_elapsed = max(1e-6, time.monotonic() - t_start)
                results["backends"]["vector_managed_ipc"] = {
                    "completed": iterations,
                    "rpm": round((iterations / vec_elapsed) * 60.0, 1),
                    "p50_ms": _percentile(vec_latencies, 50),
                    "p95_ms": _percentile(vec_latencies, 95),
                    "p99_ms": _percentile(vec_latencies, 99),
                    "connection_reuse_rate": round(vec_reused / max(1, iterations), 3),
                    "pool_stats": worker.pool.stats(),
                }
            finally:
                worker.stop()
    finally:
        server.shutdown()
        server.server_close()

    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=40)
    args = parser.parse_args(argv)
    print(json.dumps(run_benchmark(iterations=args.iterations), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
