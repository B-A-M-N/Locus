#!/usr/bin/env python3
"""Bounded mixed-provider streaming qualification for the composed gateway.

All upstreams bind to 127.0.0.1. The listener under measurement is the
production ``BoundedThreadingHTTPServer`` and the runtime is built through the
same composition root as the executable gateway. This measures admission and
worker behavior, not external provider capacity.

Example (does not contact real providers)::

    python3 benchmarks/benchmark_mixed_providers.py --runs 3 --concurrency 48
    python3 benchmarks/benchmark_mixed_providers.py --soak-seconds 60
"""
from __future__ import annotations

import argparse
import contextlib
import http.client
import json
import os
import random
import socket
import struct
import sys
import tempfile
import threading
import time
import uuid
from collections import Counter, defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

PROVIDERS = ("freeinference", "freeinference_staging", "meta", "openrouter")
SHARED_PROVIDER_ID = {
    "freeinference": "freeinference",
    "freeinference_staging": "freeinference_staging",
    "meta": "meta_model_api",
    "openrouter": "openrouter",
}
CLIENTS = ("muse", "hermes", "harvardcodex", "codex",
           *(f"agent-{index:02d}" for index in range(5, 13)))
SECRETS = {name: f"qualification-client-secret-{name}-v1" for name in CLIENTS}
MODEL = {
    "freeinference": "fi-production-qualification",
    "freeinference_staging": "fi-staging-qualification",
    "meta": "muse-spark-1.3",
    "openrouter": "openrouter-qualification",
}
PROVIDER_WEIGHTS = (0.25, 0.20, 0.40, 0.15)
RUNTIME_SAMPLE_INTERVAL_SECONDS = 0.05
TEST_ENV_KEYS = (
    "LOCUS_API_KEY", "LOCUS_STAGING_API_KEY", "LOCUS_META_API_KEY",
    "LOCUS_OPENROUTER_API_KEY",
    "LOCUS_ALLOW_LOOPBACK_HTTP", "LOCUS_SHARED_ADMISSION",
    "LOCUS_CREDENTIAL_HEALTH_FILE", "LOCUS_CONFIG_RELOAD",
    "LOCUS_LOG_FILE", "LOCUS_STATUS_API_KEY", "RUNAWAY_GUARD_HOME",
    "LOCUS_UPSTREAM_CONNECTION_REUSE",
)


def percentile(values, pct):
    if not values:
        return None
    ordered = sorted(values)
    pos = (len(ordered) - 1) * pct / 100
    lo = int(pos)
    hi = min(lo + 1, len(ordered) - 1)
    return round(ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo), 3)


def distribution(values, digits=3):
    return {
        f"p{p}": (round(percentile(values, p), digits)
                  if percentile(values, p) is not None else None)
        for p in (50, 95, 99)
    }


def _ms_distribution(values):
    values = [max(0.0, float(value)) * 1000.0 for value in values
              if isinstance(value, (int, float))
              and not isinstance(value, bool)]
    return {"samples": len(values), **distribution(values, digits=3)}


def _phase_distribution(values):
    values = [max(0.0, float(value)) for value in values
              if isinstance(value, (int, float))
              and not isinstance(value, bool)]
    return {"samples": len(values), **distribution(values, digits=3)}


def bind_serving_application(server, runtime):
    """Bind the same request-generation owner used by the real serve loop."""
    from gateway.runtime.application import GatewayApplication

    server.application = GatewayApplication(runtime=runtime)
    return server.application


ATTEMPT_PHASE_FIELDS = (
    "upstream_service_ms", "header_latency_ms",
    "first_upstream_byte_latency_ms", "first_reasoning_latency_ms",
    "first_answer_or_tool_latency_ms", "precommit_hold_ms",
    "first_downstream_commit_latency_ms", "semantic_output_to_commit_ms",
    "gateway_parse_cpu_ms", "downstream_write_block_ms",
    "transport_connect_setup_ms", "transport_request_write_ms",
    "transport_response_headers_wait_ms",
)


def rss_bytes():
    try:
        with open("/proc/self/statm", "r", encoding="ascii") as f:
            pages = int(f.read().split()[1])
        return pages * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError, IndexError):
        return None


class ProviderMetrics:
    def __init__(self):
        self.lock = threading.Lock()
        self.active = 0
        self.peak_active = 0
        self.requests = 0
        self.completed = 0
        self.errors = 0
        self.connections = 0

    def connection_opened(self):
        with self.lock:
            self.connections += 1

    def enter(self):
        with self.lock:
            self.active += 1
            self.requests += 1
            self.peak_active = max(self.peak_active, self.active)

    def leave(self, completed):
        with self.lock:
            self.active = max(0, self.active - 1)
            if completed:
                self.completed += 1
            else:
                self.errors += 1

    def snapshot(self):
        with self.lock:
            return {"active": self.active, "peak_active": self.peak_active,
                    "requests": self.requests, "completed": self.completed,
                    "errors": self.errors, "connections": self.connections}


def sse_bytes(provider, request_id, delay):
    """Yield a short but deliberately cancellable provider-native stream."""
    def event(payload):
        return b"data: " + json.dumps(payload, separators=(",", ":")).encode() + b"\n\n"

    if provider == "meta":
        response_id = "resp_" + request_id[:12]
        yield event({"type": "response.created", "response": {
            "id": response_id, "status": "in_progress", "output": []}})
        time.sleep(delay)
        yield event({"type": "response.output_text.delta", "delta": "ok"})
        time.sleep(delay)
        yield event({"type": "response.completed", "response": {
            "id": response_id, "status": "completed", "output": [
                {"type": "message", "role": "assistant", "content": [
                    {"type": "output_text", "text": "ok"}]}],
            "usage": {"input_tokens": 1, "output_tokens": 1}}})
    else:
        yield event({"choices": [{"delta": {"role": "assistant"},
                                   "finish_reason": None}]})
        time.sleep(delay)
        yield event({"choices": [{"delta": {"content": "ok"},
                                   "finish_reason": None}]})
        time.sleep(delay)
        yield event({"choices": [{"delta": {}, "finish_reason": "stop"}]})
        yield b"data: [DONE]\n\n"


def make_mock_handler(provider, metrics, delay, *, keep_alive=False):
    class MockHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "QualificationMock/1"

        def setup(self):
            super().setup()
            # Do not let the mock upstream's delayed-ACK/Nagle interaction
            # dominate the no-generation baseline. This is transport-fixture
            # hygiene, not a setting applied to the gateway or live provider.
            self.connection.setsockopt(
                socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            metrics.connection_opened()

        def log_message(self, *_args):
            return

        def do_POST(self):
            try:
                length = min(int(self.headers.get("Content-Length", "0")), 2_000_000)
                payload = json.loads(self.rfile.read(length) or b"{}")
            except Exception:
                self.send_error(400)
                return
            if not payload.get("stream"):
                self.send_error(400, "stream=true required")
                return
            metrics.enter()
            ok = False
            try:
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                if keep_alive:
                    self.send_header("Transfer-Encoding", "chunked")
                    self.send_header("Connection", "keep-alive")
                else:
                    self.send_header("Connection", "close")
                self.end_headers()
                for chunk in sse_bytes(provider, self.headers.get("X-Request-ID", "req"), delay):
                    if keep_alive:
                        self.wfile.write(("%X\r\n" % len(chunk)).encode("ascii"))
                        self.wfile.write(chunk + b"\r\n")
                    else:
                        self.wfile.write(chunk)
                    self.wfile.flush()
                if keep_alive:
                    self.wfile.write(b"0\r\n\r\n")
                    self.wfile.flush()
                ok = True
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                metrics.leave(ok)
                self.close_connection = not (keep_alive and ok)

    return MockHandler


@contextlib.contextmanager
def mock_upstream(provider, metrics, delay, *, keep_alive=False):
    class Server(ThreadingHTTPServer):
        daemon_threads = True
        request_queue_size = 512

    server = Server(("127.0.0.1", 0), make_mock_handler(
        provider, metrics, delay, keep_alive=keep_alive))
    thread = threading.Thread(target=server.serve_forever,
                              name=f"mock-{provider}", daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


@contextlib.contextmanager
def isolated_environment(temp_dir, *, connection_reuse=False):
    old = {key: os.environ.get(key) for key in TEST_ENV_KEYS}
    try:
        for key in TEST_ENV_KEYS:
            os.environ.pop(key, None)
        os.environ.update({
            "LOCUS_ALLOW_LOOPBACK_HTTP": "1",
            "LOCUS_SHARED_ADMISSION": "1",
            "LOCUS_CREDENTIAL_HEALTH_FILE": str(Path(temp_dir) / "credential-health.json"),
            "RUNAWAY_GUARD_HOME": str(Path(temp_dir) / "runaway-guard"),
            "LOCUS_API_KEY": "qualification-upstream-freeinference",
            "LOCUS_STAGING_API_KEY": "qualification-upstream-staging",
            "LOCUS_META_API_KEY": "qualification-upstream-meta",
            "LOCUS_OPENROUTER_API_KEY": "qualification-upstream-openrouter",
            "LOCUS_UPSTREAM_CONNECTION_REUSE": (
                "1" if connection_reuse else "0"),
        })
        yield
    finally:
        for key, value in old.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def make_jobs(concurrency, run_index, rng):
    providers = rng.choices(PROVIDERS, weights=PROVIDER_WEIGHTS, k=concurrency)
    jobs = [(f"q{run_index}-{i}-{uuid.uuid4().hex[:8]}",
             providers[i], CLIENTS[(i + run_index) % len(CLIENTS)])
            for i in range(concurrency)]
    rng.shuffle(jobs)
    return jobs


def summarize_single_request_samples(requests):
    """Summarize request-level timings without exposing request identities."""
    result = {}
    for provider in PROVIDERS:
        group = [item for item in requests if item["provider"] == provider]
        phases = {}
        for field in ATTEMPT_PHASE_FIELDS:
            values = [item["gateway_phase_ms"][field]
                      for item in group
                      if field in item.get("gateway_phase_ms", {})]
            if values:
                phases[field] = _phase_distribution(values)
        result[provider] = {
            "requests": len(group),
            "completed": sum(
                item["status"] == 200 and not item["error"]
                and not item["cancel_requested"] for item in group),
            "client_completion_ms": _ms_distribution([
                item["completion_seconds"] for item in group
                if item["completion_seconds"] is not None]),
            "client_ttft_ms": _ms_distribution([
                item["ttft_seconds"] for item in group
                if item["ttft_seconds"] is not None]),
            "admission_wait_ms": _ms_distribution([
                item["admission_wait_seconds"] for item in group]),
            "proxy_entry_to_first_attempt_start_ms": _phase_distribution([
                item["proxy_entry_to_first_attempt_start_ms"] for item in group
                if isinstance(item.get(
                    "proxy_entry_to_first_attempt_start_ms"),
                    (int, float))
                and not isinstance(item.get(
                    "proxy_entry_to_first_attempt_start_ms"), bool)]),
            "proxy_entry_to_admission_ms": _phase_distribution([
                item["proxy_entry_to_admission_ms"] for item in group
                if isinstance(item.get("proxy_entry_to_admission_ms"),
                              (int, float))
                and not isinstance(item.get("proxy_entry_to_admission_ms"),
                                   bool)]),
            "admission_return_to_first_attempt_start_ms": _phase_distribution([
                item["admission_return_to_first_attempt_start_ms"]
                for item in group
                if isinstance(item.get(
                    "admission_return_to_first_attempt_start_ms"),
                    (int, float))
                and not isinstance(item.get(
                    "admission_return_to_first_attempt_start_ms"), bool)]),
            "gateway_service_ms": _ms_distribution([
                item["gateway_service_seconds"] for item in group
                if item["gateway_service_seconds"] > 0]),
            "gateway_phases_ms": phases,
        }
        paired = [item for item in group
                  if item.get("direct_completion_seconds") is not None
                  and item.get("completion_seconds") is not None]
        if paired:
            result[provider]["direct_baseline"] = {
                "requests": len(paired),
                "completed": sum(
                    item.get("direct_status") == 200 for item in paired),
                "client_completion_ms": _ms_distribution([
                    item["direct_completion_seconds"] for item in paired]),
                "client_ttft_ms": _ms_distribution([
                    item["direct_ttft_seconds"] for item in paired
                    if item["direct_ttft_seconds"] is not None]),
                "gateway_minus_direct_completion_ms": _phase_distribution([
                    (item["completion_seconds"]
                     - item["direct_completion_seconds"]) * 1000
                    for item in paired]),
                "gateway_minus_direct_ttft_ms": _phase_distribution([
                    (item["ttft_seconds"] - item["direct_ttft_seconds"])
                    * 1000 for item in paired
                    if item["ttft_seconds"] is not None
                    and item["direct_ttft_seconds"] is not None]),
                "order": "alternates by sample; sequential loopback requests",
            }
    return result


def summarize_client_samples(requests):
    """Report bounded, synthetic fairness evidence per authenticated client."""
    rows = {}
    for client in CLIENTS:
        group = [item for item in requests if item["client"] == client]
        cancelled = [item for item in group if item["cancel_requested"]]
        completed = [item for item in group
                     if item["status"] == 200 and not item["error"]
                     and not item["cancel_requested"]]
        rejected = [item for item in group if item["status"] in (429, 503)]
        errors = [item for item in group if item["error"] or
                  (item["status"] is not None and item["status"] >= 400)]
        eligible = len(group) - len(cancelled)
        rows[client] = {
            "attempted": len(group),
            "completed": len(completed),
            "cancelled": len(cancelled),
            "rejected": len(rejected),
            "errors": len(errors),
            "completion_rate_excluding_cancelled": (
                round(len(completed) / eligible, 4) if eligible else None),
            "completion_ms": _ms_distribution([
                item["completion_seconds"] for item in completed
                if item["completion_seconds"] is not None]),
            "admission_wait_ms": _ms_distribution([
                item["admission_wait_seconds"] for item in group]),
        }
    rates = [row["completion_rate_excluding_cancelled"] for row in rows.values()
             if row["completion_rate_excluding_cancelled"] is not None]
    square_sum = sum(rate * rate for rate in rates)
    fairness = (round(sum(rates) ** 2 / (len(rates) * square_sum), 4)
                if rates and square_sum else None)
    return {"clients": rows, "jain_completion_rate": fairness}


def summarize_model_capacity(samples):
    """Peak model activity and adaptive ceilings by shared provider identity."""
    summary = {}
    for provider in PROVIDERS:
        runtime_provider = SHARED_PROVIDER_ID[provider]
        model_names = sorted({model for sample in samples
            for model in sample["providers"].get(runtime_provider, {})
                .get("model_capacity", {})})
        for model in model_names:
            states = [sample["providers"].get(runtime_provider, {})
                      .get("model_capacity", {}).get(model, {})
                      for sample in samples]
            summary[f"{provider}:{model}"] = {
                "active_peak": max((int(state.get("active", 0) or 0)
                                    for state in states), default=0),
                "concurrency_limit_peak": max((int(state.get(
                    "concurrency_limit", 0) or 0) for state in states),
                    default=0),
                "ceiling": max((int(state.get("ceiling", 0) or 0)
                                for state in states), default=0),
            }
    return summary


def validate_qualification_result(result):
    """Fail the soak gate on request errors or violated capacity bounds."""
    failures = []
    configuration = result.get("configuration") or {}
    observed = result.get("observed") or {}
    cleanup = result.get("cancellation_cleanup") or {}
    clients = (result.get("single_client_summary") or {}).get("clients") or {}

    if set(clients) != set(CLIENTS):
        failures.append("client result inventory is incomplete")
    for client in CLIENTS:
        row = clients.get(client) or {}
        if int(row.get("errors", 0) or 0) != 0:
            failures.append(f"{client} had {row.get('errors')} request error(s)")
        if int(row.get("rejected", 0) or 0) != 0:
            failures.append(f"{client} had {row.get('rejected')} admission rejection(s)")

    global_peak = int(observed.get("global_active_peak", 0) or 0)
    global_limit = int(configuration.get("global_limit", 0) or 0)
    if global_limit <= 0 or global_peak > global_limit:
        failures.append("global active capacity exceeded or was not measured")
    active_by_provider = observed.get("active_by_provider_peak") or {}
    provider_caps = configuration.get("provider_caps") or {}
    for provider in PROVIDERS:
        peak = int(active_by_provider.get(provider, 0) or 0)
        cap = int(provider_caps.get(provider, 0) or 0)
        if cap <= 0 or peak > cap:
            failures.append(f"{provider} active capacity exceeded or was not measured")
    queue_peak = int(observed.get("queue_depth_peak", 0) or 0)
    queue_limit = int(configuration.get("queue_size", 0) or 0)
    if queue_limit <= 0 or queue_peak > queue_limit:
        failures.append("queue capacity exceeded or was not measured")
    model_ceiling = int(configuration.get("model_ceiling", 0) or 0)
    model_peaks = observed.get("model_capacity_peak") or {}
    if not model_peaks:
        failures.append("model capacity was not measured")
    for target, state in model_peaks.items():
        peak = int((state or {}).get("active_peak", 0) or 0)
        if model_ceiling <= 0 or peak > model_ceiling:
            failures.append(f"{target} active capacity exceeded or was not measured")

    if cleanup.get("shutdown_drained") is not True:
        failures.append("gateway shutdown did not prove a clean drain")
    if int(cleanup.get("shared_active_after_cleanup", -1)) != 0:
        failures.append("active reservations remained after cleanup")
    if int(cleanup.get("queue_after_cleanup", -1)) != 0:
        failures.append("queued reservations remained after cleanup")
    if int(cleanup.get("worker_threads_remaining", -1)) != 0:
        failures.append("request worker threads remained after cleanup")

    return {"status": "PASS" if not failures else "FAIL",
            "failures": failures}


def request_url(gateway_url, provider):
    if provider == "freeinference":
        return gateway_url + "/v1/chat/completions"
    if provider == "freeinference_staging":
        return gateway_url + "/staging/v1/chat/completions"
    if provider == "meta":
        return gateway_url + "/meta/v1/responses"
    return gateway_url + "/openrouter/v1/chat/completions"


def direct_request_url(upstream_url, provider):
    path = "/v1/responses" if provider == "meta" else "/v1/chat/completions"
    return upstream_url.rstrip("/") + path


def issue_request(url, request_id, provider, client, model, cancel,
                  *, through_gateway=True):
    started = time.monotonic()
    result = {"request_id": request_id, "provider": provider, "client": client,
              "model": model, "status": None, "error": None, "cancel_requested": cancel,
              "ttft_seconds": None, "completion_seconds": None}
    parsed = urlsplit(url)
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=30)
    target = parsed.path
    body = {"model": model, "stream": True, "input": "qualify"} if provider == "meta" else {
        "model": model, "stream": True, "messages": [{"role": "user", "content": "qualify"}]}
    headers = {"Content-Type": "application/json", "X-Request-ID": request_id}
    if through_gateway:
        headers["X-FI-Gateway-Credential"] = SECRETS[client]
    else:
        headers["Authorization"] = (
            "Bearer qualification-upstream-" + provider)
    try:
        conn.request("POST", target, body=json.dumps(body), headers=headers)
        response = conn.getresponse()
        result["status"] = response.status
        if response.status < 200 or response.status >= 300:
            result["error"] = f"http_{response.status}"
            response.read()
        else:
            pending = bytearray()

            def has_first_token(frame):
                for line in frame.splitlines():
                    if not line.startswith(b"data:"):
                        continue
                    data = line[5:].strip()
                    if not data or data == b"[DONE]":
                        continue
                    try:
                        event = json.loads(data)
                    except (TypeError, ValueError):
                        continue
                    if provider == "meta":
                        if (event.get("type") == "response.output_text.delta"
                                and event.get("delta")):
                            return True
                    else:
                        for choice in event.get("choices", []):
                            if (choice.get("delta", {}).get("content")
                                    not in (None, "")):
                                return True
                return False

            cancelled = False
            while True:
                chunk = response.read1(4096)
                if not chunk:
                    break
                pending.extend(chunk)
                while b"\n\n" in pending:
                    frame, _, tail = pending.partition(b"\n\n")
                    pending[:] = tail
                    if (result["ttft_seconds"] is None
                            and has_first_token(frame)):
                        result["ttft_seconds"] = time.monotonic() - started
                        if cancel:
                            # RST after first semantic token to exercise
                            # gateway stream cancellation under real load.
                            sock = conn.sock
                            if sock is None:
                                try:
                                    sock = response.fp.raw._sock
                                except AttributeError:
                                    sock = None
                            if sock is not None and hasattr(sock, "setsockopt"):
                                sock.setsockopt(
                                    socket.SOL_SOCKET, socket.SO_LINGER,
                                    struct.pack("ii", 1, 0))
                            conn.close()
                            cancelled = True
                            break
                if cancelled:
                    break
            result["completion_seconds"] = time.monotonic() - started
            if result["ttft_seconds"] is None and not result["error"]:
                result["error"] = "stream_ended_before_first_token"
    except (OSError, http.client.HTTPException, TimeoutError) as exc:
        result["error"] = type(exc).__name__
    finally:
        conn.close()
    return result


def runtime_snapshot(controllers):
    per_provider = {}
    shared = None
    queue_total = 0
    for name, controller in controllers.items():
        status = controller.get_status()
        provider_key = (str(status.get("provider_id") or "")
                        or SHARED_PROVIDER_ID.get(name, name))
        queue_total += int(status.get("queued", 0) or 0)
        if shared is None:
            shared = status.get("shared_budget") or {}
        per_provider[provider_key] = {
            "active": int(status.get("active_upstream", 0) or 0),
            "queued": int(status.get("queued", 0) or 0),
            "model_capacity": status.get("model_capacity") or {},
        }
    shared = shared or {}
    gateway = shared.get("gateway_wide") or {}
    by_provider = shared.get("active_by_provider") or {}
    return {
        "global_active": int(gateway.get("active", 0) or 0),
        "active_by_provider": {name: int(by_provider.get(SHARED_PROVIDER_ID[name], 0) or 0)
                               for name in PROVIDERS},
        "queue_total": queue_total,
        "providers": per_provider,
    }


def run_wave(args, server, controllers, base_url, upstream_urls,
             run_index, rng):
    jobs = make_jobs(args.concurrency, run_index, rng)
    barrier = threading.Barrier(len(jobs) + 1)
    results = []
    lock = threading.Lock()
    cancel_count = round(len(jobs) * args.cancel_rate)
    cancels = {job[0] for job in jobs[:cancel_count]}

    def worker(job):
        request_id, provider, client = job
        model = MODEL[provider]
        barrier.wait()
        direct_result = None
        if args.direct_baseline and run_index % 2:
            direct_result = issue_request(
                direct_request_url(upstream_urls[provider], provider),
                request_id, provider, client, model, False,
                through_gateway=False)
        result = issue_request(
            request_url(base_url, provider), request_id, provider, client,
            model, request_id in cancels)
        if args.direct_baseline and direct_result is None:
            direct_result = issue_request(
                direct_request_url(upstream_urls[provider], provider),
                request_id, provider, client, model, False,
                through_gateway=False)
        if direct_result is not None:
            result["direct_status"] = direct_result["status"]
            result["direct_completion_seconds"] = (
                direct_result["completion_seconds"])
            result["direct_ttft_seconds"] = direct_result["ttft_seconds"]
        with lock:
            results.append(result)

    threads = [threading.Thread(target=worker, args=(job,), daemon=True)
               for job in jobs]
    for thread in threads:
        thread.start()
    started = time.monotonic()
    barrier.wait()
    for thread in threads:
        thread.join(timeout=max(35, args.queue_wait_seconds + 10))
    elapsed = time.monotonic() - started
    alive = sum(thread.is_alive() for thread in threads)
    if alive:
        raise RuntimeError(
            f"{alive} client workers remained active after the bounded wave")
    # The gateway finishes its request log from the handler's finally path;
    # allow cancellation teardown to reach that point before correlating.
    time.sleep(0.05)
    # Admission logs provide actual wait measurements and cancellation evidence.
    log_path = Path(args._log_path)
    records = []
    try:
        with log_path.open("r", encoding="utf-8") as log_file:
            log_file.seek(args._log_position)
            lines = log_file.readlines()
            args._log_position = log_file.tell()
        for line in lines:
            try:
                item = json.loads(line)
            except json.JSONDecodeError:
                continue
            if item.get("incoming_request_id") in {job[0] for job in jobs}:
                records.append(item)
    except OSError:
        pass
    by_id = {}
    for item in records:
        key = item.get("incoming_request_id")
        by_id.setdefault(key, {}).update(item)
    for result in results:
        record = by_id.get(result["request_id"], {})
        result["proxy_entry_to_first_attempt_start_ms"] = record.get(
            "proxy_entry_to_first_attempt_start_ms")
        result["proxy_entry_to_admission_ms"] = record.get(
            "proxy_entry_to_admission_ms")
        result["admission_return_to_first_attempt_start_ms"] = record.get(
            "admission_return_to_first_attempt_start_ms")
        result["admission_wait_seconds"] = max(0.0, float(record.get("admission_wait_ms", 0) or 0) / 1000)
        result["gateway_service_seconds"] = max(
            0.0, float(record.get("upstream_service_ms", 0) or 0) / 1000)
        attempts = record.get("physical_attempts")
        if not isinstance(attempts, list):
            attempts = []
        phase_values = {}
        for field in ATTEMPT_PHASE_FIELDS:
            observed = []
            for attempt in attempts:
                value = attempt.get(field) if isinstance(attempt, dict) else None
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    observed.append(max(0.0, float(value)))
            if observed:
                # Service/CPU/blocking durations accumulate across physical
                # attempts; first-event timings belong to the first attempt.
                cumulative = field in {
                    "upstream_service_ms", "gateway_parse_cpu_ms",
                    "downstream_write_block_ms",
                }
                phase_values[field] = (
                    sum(observed) if cumulative else observed[0])
        result["gateway_phase_ms"] = phase_values
        result["cancellation_observed"] = record.get("cancellation_cause") == "client_disconnected"
        result["gateway_error"] = record.get("error_code") or record.get("error")
    counts = Counter(result["provider"] for result in results)
    metrics = {}
    for provider in PROVIDERS:
        group = [r for r in results if r["provider"] == provider]
        complete = [r for r in group if r["status"] == 200 and not r["cancel_requested"]]
        errors = [r for r in group if r["error"] or (r["status"] is not None and r["status"] >= 400)]
        rejected = [r for r in group if r["status"] in (429, 503)]
        metrics[provider] = {
            "attempted": len(group), "completed": len(complete),
            "errors": len(errors), "rejected": len(rejected),
            "throughput_rps": round(len(complete) / elapsed, 3) if elapsed else 0,
            "completion_seconds": distribution([r["completion_seconds"] for r in complete
                                                 if r["completion_seconds"] is not None]),
            "ttft_seconds": distribution([r["ttft_seconds"] for r in group
                                           if r["ttft_seconds"] is not None]),
            "admission_wait_seconds": distribution([r["admission_wait_seconds"] for r in group]),
            "gateway_service_seconds": distribution([
                r["gateway_service_seconds"] for r in group
                if r["gateway_service_seconds"] > 0]),
            "gateway_phases_ms": {
                field: distribution([
                    result["gateway_phase_ms"][field]
                    for result in group
                    if field in result["gateway_phase_ms"]
                ])
                for field in ATTEMPT_PHASE_FIELDS
                if any(field in result["gateway_phase_ms"]
                       for result in group)
            },
            "cancellation_requested": sum(r["cancel_requested"] for r in group),
            "cancellation_observed": sum(r["cancellation_observed"] for r in group),
            "error_kinds": dict(Counter(r["error"] or r["gateway_error"] for r in errors)),
        }
    return {"run": run_index, "elapsed_seconds": round(elapsed, 3),
            "attempted": len(jobs), "client_threads_still_running": alive,
            "providers": metrics, "result_count": len(results),
            "status_counts": dict(Counter(str(r["status"]) for r in results)),
            "private_results": results}


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--concurrency", type=int, default=48)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--duration-seconds", type=float, default=0,
                        help="repeat burst waves until this bounded duration expires")
    parser.add_argument("--soak-seconds", type=float, default=0,
                        help="alias for --duration-seconds; hard maximum 600 seconds")
    parser.add_argument("--global-limit", type=int, default=48)
    parser.add_argument("--freeinference-cap", type=int, default=16)
    parser.add_argument("--staging-cap", type=int, default=8)
    parser.add_argument("--meta-cap", type=int, default=24)
    parser.add_argument("--openrouter-cap", type=int, default=12)
    parser.add_argument("--workers", type=int, default=96)
    parser.add_argument("--client-limit", type=int, default=4)
    parser.add_argument("--credential-limit", type=int, default=12)
    parser.add_argument("--model-initial", type=int, default=8)
    parser.add_argument("--model-ceiling", type=int, default=12)
    parser.add_argument("--queue-size", type=int, default=96)
    parser.add_argument("--client-queue-size", type=int, default=16)
    parser.add_argument("--queue-wait-seconds", type=float, default=25)
    parser.add_argument("--mock-delay-ms", type=float, default=35)
    parser.add_argument("--cancel-rate", type=float, default=0.05)
    parser.add_argument(
        "--direct-baseline", action="store_true",
        help="pair sequential gateway/direct requests to the same loopback fixture (requires --concurrency 1)")
    parser.add_argument("--seed", type=int, default=1729)
    parser.add_argument("--output", type=Path)
    return parser


def validate_args(args):
    duration = max(args.duration_seconds, args.soak_seconds)
    if duration > 600:
        raise SystemExit("soak duration is bounded to 600 seconds")
    if args.concurrency < 1 or args.concurrency > 512:
        raise SystemExit("--concurrency must be in [1, 512]")
    if args.runs < 1 or args.runs > 100:
        raise SystemExit("--runs must be in [1, 100]")
    if min(args.global_limit, args.freeinference_cap, args.staging_cap,
           args.meta_cap, args.openrouter_cap, args.workers,
           args.client_limit, args.credential_limit, args.model_initial,
           args.model_ceiling, args.queue_size, args.client_queue_size) < 1:
        raise SystemExit("all configured limits must be positive")
    if max(args.freeinference_cap, args.staging_cap, args.meta_cap,
           args.openrouter_cap) > args.global_limit:
        raise SystemExit("each provider cap must be <= the hard global limit")
    if args.model_ceiling < args.model_initial:
        raise SystemExit("model ceiling must be >= model initial limit")
    if args.client_queue_size > args.queue_size:
        raise SystemExit("per-client queue must be <= global queue")
    if args.cancel_rate < 0 or args.cancel_rate > 0.5:
        raise SystemExit("--cancel-rate must be in [0, 0.5]")
    if args.direct_baseline and args.concurrency != 1:
        raise SystemExit("--direct-baseline requires --concurrency 1")
    if args.queue_wait_seconds <= 0 or args.mock_delay_ms < 0:
        raise SystemExit("queue wait must be positive and mock delay non-negative")
    return duration


def run(args):
    duration = validate_args(args)
    repo = args.repo.resolve()
    if not (repo / "gateway" / "runtime" / "server.py").is_file():
        raise SystemExit(f"gateway source not found under {repo}")
    sys.path.insert(0, str(repo))
    from gateway.config import ClientCredential, GatewayConfig
    from gateway.runtime.composition import build_runtime, publish_runtime_to_handler
    from gateway.runtime.entrypoint import GatewayHandler
    from gateway.runtime.server import BoundedThreadingHTTPServer, shutdown_runtime

    providers = {name: ProviderMetrics() for name in PROVIDERS}
    result = {"schema": "locus.mixed-provider-qualification.v1",
              "configuration": {
                  "concurrency": args.concurrency, "runs": args.runs,
                  "duration_seconds": duration, "global_limit": args.global_limit,
                  "provider_caps": dict(zip(PROVIDERS, (args.freeinference_cap,
                      args.staging_cap, args.meta_cap, args.openrouter_cap))),
                  "provider_mix_weights": dict(zip(PROVIDERS, PROVIDER_WEIGHTS)),
                  "runtime_sample_interval_seconds": RUNTIME_SAMPLE_INTERVAL_SECONDS,
                  "workers": args.workers, "client_limit": args.client_limit,
                  "credential_limit": args.credential_limit,
                  "model_initial": args.model_initial,
                  "model_ceiling": args.model_ceiling,
                  "queue_size": args.queue_size,
                  "client_queue_size": args.client_queue_size,
                  "queue_wait_seconds": args.queue_wait_seconds,
                  "cancel_rate": args.cancel_rate,
                  "direct_baseline": args.direct_baseline,
                  "mock_delay_ms": args.mock_delay_ms,
                  "upstreams": "isolated loopback only"},
              "runs": [], "cancellation_cleanup": {}}
    with tempfile.TemporaryDirectory(prefix="locus-mixed-provider-") as temp_dir:
      with isolated_environment(temp_dir):
        with contextlib.ExitStack() as stack:
            urls = {p: stack.enter_context(mock_upstream(
                p, providers[p], args.mock_delay_ms / 1000)) for p in PROVIDERS}
            config = GatewayConfig(
                bind="127.0.0.1", port=0,
                upstream=urls["freeinference"], provider_id="freeinference",
                upstreams={"staging": urls["freeinference_staging"],
                           "meta": urls["meta"],
                           "openrouter": urls["openrouter"]},
                environment_providers={"freeinference": "freeinference",
                                       "staging": "freeinference_staging",
                                       "meta": "meta_model_api",
                                       "openrouter": "openrouter"},
                max_concurrent_global=args.global_limit,
                max_concurrent_per_client=args.client_limit,
                max_concurrent_per_credential=args.credential_limit,
                max_concurrent_per_model=args.model_initial,
                model_max_concurrent=args.model_ceiling,
                max_queue_size=args.queue_size,
                max_queued_per_client=args.client_queue_size,
                max_queue_wait_seconds=args.queue_wait_seconds,
                max_inbound_connections=args.workers,
                provider_limits={"freeinference": args.freeinference_cap,
                                 "freeinference_staging": args.staging_cap,
                                 "meta_model_api": args.meta_cap,
                                 "openrouter": args.openrouter_cap},
                client_identity_mode="authenticated",
                client_credentials=tuple(ClientCredential(n, s) for n, s in SECRETS.items()),
                client_permissions={n: ("traffic:use",) for n in CLIENTS},
                max_retries_small=0, retry_base_seconds=0,
                retry_max_seconds=0, retry_jitter=0, retry_total_seconds=0,
                request_header_timeout=5, log_enabled=True,
            )
            runtime = build_runtime(config, source="mixed-provider-qualification")
            publish_runtime_to_handler(runtime, GatewayHandler)
            log_path = Path(temp_dir) / "gateway.jsonl"
            log_handle = log_path.open("a", encoding="utf-8", buffering=1)
            GatewayHandler.log_file_handle = log_handle
            args._log_path = str(log_path)
            args._log_position = 0
            server = BoundedThreadingHTTPServer(
                ("127.0.0.1", 0), GatewayHandler,
                max_workers=args.workers, header_timeout=5)
            bind_serving_application(server, runtime)
            serve_thread = threading.Thread(target=server.serve_forever,
                                            name="gateway-listener", daemon=True)
            serve_thread.start()
            base_url = f"http://127.0.0.1:{server.server_port}"
            sample_stop = threading.Event()
            samples = []

            def sample_runtime():
                while not sample_stop.is_set():
                    snap = runtime_snapshot(runtime.generation.controllers)
                    snap["rss_bytes"] = rss_bytes()
                    snap["timestamp"] = time.monotonic()
                    samples.append(snap)
                    sample_stop.wait(RUNTIME_SAMPLE_INTERVAL_SECONDS)

            sampler = threading.Thread(target=sample_runtime, daemon=True)
            sampler.start()
            rng = random.Random(args.seed)
            request_samples = []
            try:
                deadline = time.monotonic() + duration if duration else None
                index = 1
                while ((index <= args.runs) if deadline is None
                       else time.monotonic() < deadline):
                    wave = run_wave(args, server, runtime.generation.controllers,
                                    base_url, urls, index, rng)
                    request_samples.extend(wave["private_results"])
                    result["runs"].append({k: v for k, v in wave.items()
                                           if k != "private_results"})
                    index += 1
                    if deadline is not None and time.monotonic() < deadline:
                        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
            finally:
                # Let downstream disconnect handling and upstream generators settle before shutdown.
                time.sleep(0.1)
                sample_stop.set()
                sampler.join(timeout=1)
                before = runtime_snapshot(runtime.generation.controllers)
                shutdown_started = time.monotonic()
                clean = shutdown_runtime(server, timeout=5,
                                         controllers=runtime.generation.controllers,
                                         runtime=runtime)
                serve_thread.join(timeout=2)
                cleanup_deadline = time.monotonic() + 2
                while time.monotonic() < cleanup_deadline:
                    after = runtime_snapshot(runtime.generation.controllers)
                    if after["global_active"] == 0 and after["queue_total"] == 0:
                        break
                    time.sleep(0.02)
                after = runtime_snapshot(runtime.generation.controllers)
                GatewayHandler.log_file_handle = None
                log_handle.close()
                result["cancellation_cleanup"] = {
                    "shared_active_before_shutdown": before["global_active"],
                    "shared_active_after_cleanup": after["global_active"],
                    "queue_after_cleanup": after["queue_total"],
                    "shutdown_drained": bool(clean),
                    "cleanup_seconds": round(time.monotonic() - shutdown_started, 3),
                    "worker_threads_remaining": server.active_requests,
                }
    result["provider_upstreams"] = {name: metric.snapshot() for name, metric in providers.items()}
    result["single_request_summary"] = summarize_single_request_samples(
        request_samples)
    result["single_client_summary"] = summarize_client_samples(request_samples)
    result["observed"] = {
        "global_active_peak": max((s["global_active"] for s in samples), default=0),
        "active_by_provider_peak": {p: max((s["active_by_provider"].get(p, 0) for s in samples), default=0)
                                    for p in PROVIDERS},
        "queue_depth_peak": max((s["queue_total"] for s in samples), default=0),
        "provider_queue_depth_peak": {
            provider: max((sample["providers"].get(
                SHARED_PROVIDER_ID[provider], {}).get("queued", 0)
                for sample in samples), default=0)
            for provider in PROVIDERS
        },
        "model_capacity_peak": summarize_model_capacity(samples),
        "rss_peak_bytes": max((s["rss_bytes"] for s in samples if s["rss_bytes"] is not None), default=None),
        "sample_count": len(samples),
    }
    result["qualification"] = validate_qualification_result(result)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return result


def main():
    parser = build_parser()
    args = parser.parse_args()
    try:
        result = run(args)
        if result["qualification"]["status"] != "PASS":
            for failure in result["qualification"]["failures"]:
                print("QUALIFICATION FAILURE: " + failure, file=sys.stderr)
            raise SystemExit(1)
    except KeyboardInterrupt:
        raise SystemExit(130)


if __name__ == "__main__":
    main()
