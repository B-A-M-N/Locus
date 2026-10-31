#!/usr/bin/env python3
"""Deterministic loopback SSE goodput qualification for the real gateway.

Examples:
  python3 benchmarks/benchmark_backpressure.py --repo . --output benchmarks/results/current.json
  python3 benchmarks/benchmark_backpressure.py --compare /tmp/fi-gateway-jev-candidate

Only stdlib networking is used. The mock provider never leaves 127.0.0.1.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

CONCURRENCIES = (1, 2, 4, 8, 16, 32, 64, 128, 256)
RUNS = 2
SECRETS = {
    "muse": "benchmark-muse-credential",
    "hermes": "benchmark-hermes-credential",
    "harvardcodex": "benchmark-harvardcodex-credential",
    "codex": "benchmark-codex-credential",
}


def model_for_client(client):
    return {
        "muse": "muse-qualification",
        "hermes": "hermes-qualification",
        "harvardcodex": "harvardcodex-qualification",
        "codex": "codex-qualification",
    }[client]


def load_harness(repo: Path):
    # A comparison alternates source trees in one coordinator process. Remove
    # imported gateway modules so the next case cannot reuse the previous tree.
    for name in list(sys.modules):
        if (name == "fi_gateway" or name == "gateway" or name.startswith("gateway.")
                or name == "runaway_guard" or name.startswith("runaway_guard.")):
            del sys.modules[name]
    sys.path.insert(0, str(repo))
    spec = importlib.util.spec_from_file_location("_benchmark_harness", repo / "verify/_harness.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def percentile(values, pct):
    if not values:
        return None
    ordered = sorted(values)
    pos = (len(ordered) - 1) * pct / 100
    lo, hi = int(pos), min(int(pos) + 1, len(ordered) - 1)
    return round(ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo), 3)


def summarize(values):
    return {f"p{p}": percentile(values, p) for p in (50, 95, 99)}


def revision(repo: Path):
    try:
        return subprocess.check_output(
            ["git", "-C", str(repo), "rev-parse", "HEAD"],
            text=True, stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def make_config(GatewayConfig, ClientCredential, upstream_url, *,
                global_limit=256, client_limit=64, model_initial=32,
                model_ceiling=128):
    grants = {name: ("traffic:use",) for name in SECRETS}
    return GatewayConfig(
        upstream=upstream_url,
        provider_id="meta",
        client_identity_mode="authenticated",
        client_credentials=tuple(ClientCredential(name, secret) for name, secret in SECRETS.items()),
        client_permissions=grants,
        max_concurrent_global=global_limit,
        max_concurrent_per_client=client_limit,
        max_concurrent_per_model=model_initial,
        model_max_concurrent=model_ceiling,
        max_queue_size=64,
        max_queued_per_client=32,
        max_queue_wait_seconds=3.0,
        max_inbound_connections=128,
        max_retries_small=0,
        retry_base_seconds=0,
        retry_max_seconds=0,
        retry_jitter=0,
        retry_total_seconds=1,
    )


def make_sse_response(provider_metrics):
  lock = threading.Lock()

  def sse_response(hit, handler):
    # Stable 25 ms header/first-event delay, then one content frame and terminal.
    try:
        request = json.loads(hit.get("body", b"{}").decode("utf-8"))
        model = str(request.get("model", "unknown"))
    except (json.JSONDecodeError, UnicodeDecodeError, AttributeError):
        model = "unknown"
    client = next((name for name in SECRETS if model.startswith(name + "-")),
                  "unknown")
    with lock:
        provider_metrics["active"] += 1
        provider_metrics["peak_active"] = max(provider_metrics["peak_active"], provider_metrics["active"])
        provider_metrics["requests"] += 1
        active_by_model = provider_metrics.setdefault("active_by_model", {})
        active_by_client = provider_metrics.setdefault("active_by_client", {})
        active_by_model[model] = active_by_model.get(model, 0) + 1
        active_by_client[client] = active_by_client.get(client, 0) + 1
        peak_by_model = provider_metrics.setdefault("peak_by_model", {})
        peak_by_client = provider_metrics.setdefault("peak_by_client", {})
        peak_by_model[model] = max(peak_by_model.get(model, 0), active_by_model[model])
        peak_by_client[client] = max(peak_by_client.get(client, 0), active_by_client[client])
    try:
      time.sleep(0.025)
      payloads = [
        b'data: {"choices":[{"delta":{"content":"ok"},"finish_reason":null}]}\n\n',
        b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n',
        b"data: [DONE]\n\n",
      ]
      handler.send_response(200)
      handler.send_header("Content-Type", "text/event-stream")
      handler.send_header("Cache-Control", "no-cache")
      handler.send_header("Connection", "close")
      handler.end_headers()
      for item in payloads:
        handler.wfile.write(item)
        handler.wfile.flush()
        time.sleep(0.003)
      handler.close_connection = True
      return None
    finally:
      with lock:
        provider_metrics["active"] -= 1
        provider_metrics["active_by_model"][model] -= 1
        provider_metrics["active_by_client"][client] -= 1
  return sse_response


def configure_shared_gateway(harness, gateway, config):
    """Replace the harness's standalone controller with the runtime builder."""
    from gateway.admission import SharedAdmissionBudget
    try:
        from gateway.runtime.entrypoint import build_controllers
    except ImportError:
        from fi_gateway import build_controllers
    try:
        from gateway.runtime.composition_helpers import shared_admission_policy_config
    except ImportError:
        shared_admission_policy_config = None

    for controller in gateway.controllers.values():
        controller.close()
    # The original source predates the scoped-ceiling correction. Retain its
    # base=4 shared budget to make the original defect reproducible.
    budget_config = shared_admission_policy_config(config) if shared_admission_policy_config else config
    shared_budget = SharedAdmissionBudget.from_config(budget_config)
    gateway.controllers = build_controllers(
        config, shared_budget=shared_budget, account="benchmark-meta-account"
    )
    handler = gateway._GatewayHandler
    handler.admission_controllers = gateway.controllers
    handler.admission_controller = gateway.controllers[config.provider_id]
    handler.environments = {name: controller.route.upstream_root
                            for name, controller in gateway.controllers.items()}
    return budget_config.max_concurrent_per_client


def run_case(repo: Path, concurrency: int, run_no: int, mix=None,
             workload_name="mixed", meta_client_limit=64,
             global_limit=256, client_limit=64, model_initial=32,
             model_ceiling=128):
    harness = load_harness(repo)
    from gateway.config import ClientCredential, GatewayConfig

    provider_metrics = {"active": 0, "peak_active": 0, "requests": 0}
    server_class = harness.ThreadingHTTPServer
    old_queue_size = server_class.request_queue_size
    # The stdlib default listen backlog is only 5; a larger barrier can then
    # reset client connections before GatewayHandler runs. Keep it above the
    # largest qualified wave so this measures gateway admission and goodput.
    server_class.request_queue_size = 512
    with harness.pin_loopback_env(), harness.running_upstream(make_sse_response(provider_metrics)) as upstream:
        config = make_config(
            GatewayConfig, ClientCredential, upstream.url,
            global_limit=global_limit,
            client_limit=client_limit,
            model_initial=model_initial,
            model_ceiling=model_ceiling)
        env_override = {"FI_GW_META_MAX_PER_CLIENT": str(meta_client_limit)}
        with harness.pinned_env(env_override):
          gateway_cm = harness.running_gateway(config)
          gateway = gateway_cm.__enter__()
          shared_client_ceiling = configure_shared_gateway(harness, gateway, config)
          local_client_ceiling = gateway.controllers[config.provider_id].config.max_concurrent_per_client
          if local_client_ceiling != meta_client_limit:
              raise AssertionError(
                  f"Meta local client ceiling mismatch: local={local_client_ceiling}, "
                  f"expected={meta_client_limit}; shared={shared_client_ceiling}"
              )
          try:
            from gateway import guard as guard_adapter
            guard_source = getattr(guard_adapter, "_RG_SOURCE", "unknown")
            jobs = []
            if mix:
                index = 0
                for client, count in mix.items():
                    model = "muse-code" if client == "muse" else model_for_client(client)
                    for _ in range(count):
                        jobs.append((f"r{run_no}-{workload_name}-n{index}", client, model))
                        index += 1
            else:
                for i in range(concurrency):
                    client = tuple(SECRETS)[i % len(SECRETS)]
                    model = model_for_client(client)
                    jobs.append((f"r{run_no}-c{concurrency}-n{i}", client, model))
            barrier = threading.Barrier(len(jobs) + 1)
            results = {}
            result_lock = threading.Lock()
            finished = threading.Event()
            rss_samples = []
            capacity_samples = {
                "shared_global_peak": 0,
                "per_model_peak": {},
                "per_client_peak": {},
            }

            def sample_rss():
                while not finished.is_set():
                    try:
                        with open("/proc/self/statm", "r", encoding="ascii") as f:
                            pages = int(f.read().split()[1])
                        rss_samples.append(pages * os.sysconf("SC_PAGE_SIZE"))
                    except (OSError, ValueError, IndexError):
                        pass
                    try:
                        status = gateway.controllers[config.provider_id].get_status()
                        shared = status.get("shared_budget") or {}
                        global_active = (shared.get("gateway_wide") or {}).get(
                            "active", status.get("active_upstream", 0)
                        )
                        capacity_samples["shared_global_peak"] = max(
                            capacity_samples["shared_global_peak"], int(global_active or 0)
                        )
                        for model, active in (status.get("active_by_model") or {}).items():
                            peaks = capacity_samples["per_model_peak"]
                            peaks[model] = max(peaks.get(model, 0), int(active or 0))
                        for client, active in (status.get("active_by_client") or {}).items():
                            peaks = capacity_samples["per_client_peak"]
                            peaks[client] = max(peaks.get(client, 0), int(active or 0))
                    except Exception:
                        pass
                    time.sleep(0.005)

            sampler = threading.Thread(target=sample_rss, daemon=True)
            sampler.start()

            def request(job):
                request_id, client, model = job
                body = json.dumps({"model": model, "messages": [], "stream": True}).encode()
                req = urllib.request.Request(
                    gateway.url + "/v1/chat/completions", data=body, method="POST",
                    headers={
                        "Content-Type": "application/json",
                        "X-FI-Gateway-Credential": SECRETS[client],
                        "X-Request-ID": request_id,
                    },
                )
                barrier.wait()
                started = time.monotonic()
                first_event = None
                content = bytearray()
                status = 0
                try:
                    response = urllib.request.urlopen(req, timeout=12)
                    status = response.status
                    while True:
                        # read1 returns currently available stream data instead
                        # of waiting to fill the whole requested byte count.
                        chunk = response.read1(256)
                        if not chunk:
                            break
                        if first_event is None:
                            first_event = (time.monotonic() - started) * 1000
                        content.extend(chunk)
                except urllib.error.HTTPError as exc:
                    status = exc.code
                    content.extend(exc.read())
                except Exception as exc:
                    content.extend(("CLIENT_ERROR:" + type(exc).__name__).encode())
                elapsed = (time.monotonic() - started) * 1000
                body_out = bytes(content)
                has_done = b"[DONE]" in body_out
                finish_stop = any(
                    re.search(rb'"finish_reason"\s*:\s*"stop"', line)
                    for line in body_out.splitlines()
                )
                item = {
                    "request_id": request_id,
                    "client": client,
                    "status": status,
                    "first_event_ms": round(first_event, 3) if first_event is not None else None,
                    "completion_ms": round(elapsed, 3),
                    "terminal_valid": status == 200 and has_done and finish_stop,
                    "response_bytes": len(body_out),
                    "client_error": next((piece.decode(errors="replace").split(":", 1)[1]
                                           for piece in [body_out] if piece.startswith(b"CLIENT_ERROR:")), ""),
                }
                with result_lock:
                    results[request_id] = item

            threads = [threading.Thread(target=request, args=(job,), daemon=True) for job in jobs]
            for thread in threads:
                thread.start()
            wave_started = time.monotonic()
            barrier.wait()
            for thread in threads:
                thread.join(timeout=30)
            wave_elapsed = time.monotonic() - wave_started
            finished.set()
            sampler.join(timeout=1)

            log_entries = gateway.log_entries()
            request_logs = {entry.get("incoming_request_id"): entry for entry in log_entries}
            for item in results.values():
                entry = request_logs.get(item["request_id"], {})
                item["admission_wait_ms"] = entry.get("admission_wait_ms")
                item["admission_state"] = entry.get("admission_state", "")
                item["gateway_error_code"] = entry.get("gateway_error_code", "")
                item["final_gateway_outcome"] = entry.get("final_gateway_outcome", "")
                item["terminal_logged"] = entry.get("terminal_event_present")
                item["rate_limit_scope"] = entry.get("rate_limit_scope", "")
                item["retry_admission_reason"] = entry.get("retry_admission_reason", "")
            valid = [x for x in results.values() if x["terminal_valid"]]
            rejected = [x for x in results.values() if 400 <= x["status"] < 600]
            client_failures = [x for x in results.values() if x["status"] == 0]
            admission = [x["admission_wait_ms"] for x in results.values() if x.get("admission_wait_ms") is not None]
            first = [x["first_event_ms"] for x in results.values() if x.get("first_event_ms") is not None]
            completion = [x["completion_ms"] for x in valid]
            statuses = [gateway.controllers[config.provider_id].get_status()]
            shared_status = statuses[0].get("shared_budget") or {}
            anomalies = sum(int(s.get("accounting_anomalies", 0)) for s in statuses)
            anomalies += int(shared_status.get("accounting_anomalies", 0))
            circuits = [c for s in statuses for c in s.get("circuits", [])]
            circuit_openings = sum(int(c.get("open_count", 0)) for c in circuits)
            observed_model_peaks = dict(provider_metrics.get("peak_by_model", {}))
            for model, active in capacity_samples["per_model_peak"].items():
                observed_model_peaks[model] = max(observed_model_peaks.get(model, 0), active)
            observed_client_peaks = dict(provider_metrics.get("peak_by_client", {}))
            for client, active in capacity_samples["per_client_peak"].items():
                observed_client_peaks[client] = max(observed_client_peaks.get(client, 0), active)
            observed_global_peak = max(provider_metrics["peak_active"], capacity_samples["shared_global_peak"])
            capacity_assertions = {
                "shared_global_peak_within_limit": observed_global_peak <= config.max_concurrent_global,
                "per_model_reservation_peaks_within_limit": all(v <= config.model_max_concurrent for v in observed_model_peaks.values()),
                "per_client_reservation_peaks_le_limit": all(v <= meta_client_limit for k, v in observed_client_peaks.items() if k != "unknown"),
            }
            if not all(capacity_assertions.values()):
                raise AssertionError(f"upstream concurrency ceiling exceeded: {capacity_assertions}; provider={provider_metrics}")
            by_client = {}
            for client in SECRETS:
                attributed = [x for x in results.values() if x["client"] == client]
                client_completed = sum(1 for x in attributed if x["terminal_valid"])
                by_client[client] = {
                    "requests": len(attributed),
                    "completed_terminal_sse": client_completed,
                    "goodput_rps": round(client_completed / max(wave_elapsed, 1e-9), 3),
                    "admission_wait_ms": summarize([x["admission_wait_ms"] for x in attributed if x.get("admission_wait_ms") is not None]),
                    "first_event_ms": summarize([x["first_event_ms"] for x in attributed if x.get("first_event_ms") is not None]),
                    "completion_ms": summarize([x["completion_ms"] for x in attributed if x["terminal_valid"]]),
                    "rejections": sum(1 for x in attributed if 400 <= x["status"] < 600),
                    "client_failures": sum(1 for x in attributed if x["status"] == 0),
                }
            return {
                "concurrency": concurrency,
                "run": run_no,
                "workload": workload_name,
                "runaway_guard_source": guard_source,
                "client_mix": mix or {
                    client: sum(1 for i in range(concurrency)
                                if tuple(SECRETS)[i % len(SECRETS)] == client)
                    for client in SECRETS
                },
                "requests": len(jobs),
                "completed_terminal_sse": len(valid),
                "goodput_rps": round(len(valid) / max(wave_elapsed, 1e-9), 3),
                "elapsed_seconds": round(wave_elapsed, 6),
                "by_client": by_client,
                "admission_wait_ms": summarize(admission),
                "first_event_ms": summarize(first),
                "completion_ms": summarize(completion),
                "rejections": len(rejected),
                "client_failures": len(client_failures),
                "rejection_statuses": {str(code): sum(1 for x in rejected if x["status"] == code) for code in sorted({x["status"] for x in rejected})},
                "rejection_codes": {code: sum(1 for x in rejected if x["gateway_error_code"] == code) for code in sorted({x["gateway_error_code"] for x in rejected})},
                "rejection_scopes": {scope: sum(1 for x in rejected if x["rate_limit_scope"] == scope) for scope in sorted({x["rate_limit_scope"] for x in rejected})},
                "rejection_reasons": {reason: sum(1 for x in rejected if x["retry_admission_reason"] == reason) for reason in sorted({x["retry_admission_reason"] for x in rejected})},
                "circuit_openings": circuit_openings,
                "reservation_anomalies": anomalies,
                "peak_rss_bytes_sampled": max(rss_samples) if rss_samples else None,
                "upstream_peak_active": provider_metrics["peak_active"],
                "upstream_peak_by_model": dict(provider_metrics.get("peak_by_model", {})),
                "upstream_peak_by_client": dict(provider_metrics.get("peak_by_client", {})),
                "observed_shared_global_peak": observed_global_peak,
                "observed_controller_peak_by_model": capacity_samples["per_model_peak"],
                "observed_controller_peak_by_client": capacity_samples["per_client_peak"],
                "capacity_assertions": capacity_assertions,
                "results": list(results.values()),
                "controller_state": {
                    "health_state": statuses[0].get("health_state"),
                    "active_upstream_at_completion": statuses[0].get("active_upstream"),
                    "queued_at_completion": statuses[0].get("queued"),
                    "shared_gateway": (shared_status.get("gateway_wide") or {}),
                    "shared_accounting_anomalies": shared_status.get("accounting_anomalies", 0),
                },
                "effective_policy": {
                    "provider_environment": config.provider_id,
                    "base_max_concurrent_global": config.max_concurrent_global,
                    "base_max_concurrent_per_client": config.max_concurrent_per_client,
                    "scoped_max_concurrent_per_client": meta_client_limit,
                    "scoped_setting": f"FI_GW_META_MAX_PER_CLIENT={meta_client_limit}",
                    "shared_budget_max_per_client": shared_client_ceiling,
                    "local_max_concurrent_per_client": local_client_ceiling,
                    "per_model_limit": config.max_concurrent_per_model,
                    "model_ceiling": config.model_max_concurrent,
                    "queue_limit": config.max_queue_size,
                    "per_client_queue_limit": config.max_queued_per_client,
                    "admission_deadline_seconds": config.max_queue_wait_seconds,
                    "retries": 0,
                    "upstream": "loopback mock",
                    "shared_client_ceiling_matches_meta": shared_client_ceiling == meta_client_limit,
                },
            }
          finally:
            gateway_cm.__exit__(None, None, None)
    server_class.request_queue_size = old_queue_size


def run_matrix(repo: Path, concurrencies, runs, label, *, global_limit,
               client_limit, model_initial, model_ceiling, meta_client_limit):
    out = []
    for c in concurrencies:
        for r in range(1, runs + 1):
            print(f"[{label}] concurrency={c} run={r}/{runs}", flush=True)
            out.append(run_case(
                repo, c, r, meta_client_limit=meta_client_limit,
                global_limit=global_limit, client_limit=client_limit,
                model_initial=model_initial, model_ceiling=model_ceiling))
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", default=".", help="gateway source tree to exercise")
    parser.add_argument("--compare", help="run current and this baseline repo in alternating order")
    parser.add_argument("--concurrencies", default=",".join(map(str, CONCURRENCIES)))
    parser.add_argument("--runs", type=int, default=RUNS)
    parser.add_argument("--output", help="write full JSON result here")
    parser.add_argument("--label", default="current")
    parser.add_argument("--exact-burst-runs", type=int, default=2,
                        help="also qualify 20 Muse-code plus 4 Hermes requests per side")
    parser.add_argument("--meta-client-limit", type=int, default=64,
                        help="effective Meta and shared per-client concurrency limit")
    parser.add_argument("--global-limit", type=int, default=256,
                        help="hard gateway-wide concurrency ceiling")
    parser.add_argument("--client-limit", type=int, default=64,
                        help="base per-client concurrency before Meta override")
    parser.add_argument("--model-initial", type=int, default=32,
                        help="initial per-model concurrency")
    parser.add_argument("--model-ceiling", type=int, default=128,
                        help="adaptive per-model concurrency ceiling")
    parser.add_argument("--runaway-guard-home", default="/home/bamn/runaway_guard",
                        help="shared runaway guard checkout pinned for both source trees")
    args = parser.parse_args()
    repo = Path(args.repo).resolve()
    guard_home = Path(args.runaway_guard_home).resolve()
    if not (guard_home / "runaway_guard" / "__init__.py").is_file():
        parser.error(f"shared runaway guard not found under {guard_home}")
    os.environ["RUNAWAY_GUARD_HOME"] = str(guard_home)
    concurrencies = tuple(int(v) for v in args.concurrencies.split(","))
    if args.compare:
        baseline = Path(args.compare).resolve()
        baseline_results, current_results = [], []
        for c in concurrencies:
            for r in range(1, args.runs + 1):
                first_repo, first_label = (baseline, "baseline") if (r % 2) else (repo, "current")
                second_repo, second_label = (repo, "current") if (r % 2) else (baseline, "baseline")
                print(f"[{first_label}] concurrency={c} run={r}/{args.runs}", flush=True)
                a = run_case(first_repo, c, r, meta_client_limit=args.meta_client_limit,
                             global_limit=args.global_limit, client_limit=args.client_limit,
                             model_initial=args.model_initial, model_ceiling=args.model_ceiling)
                print(f"[{second_label}] concurrency={c} run={r}/{args.runs}", flush=True)
                b = run_case(second_repo, c, r, meta_client_limit=args.meta_client_limit,
                             global_limit=args.global_limit, client_limit=args.client_limit,
                             model_initial=args.model_initial, model_ceiling=args.model_ceiling)
                (baseline_results if first_label == "baseline" else current_results).append(a)
                (baseline_results if second_label == "baseline" else current_results).append(b)
        result = {"baseline_repo": str(baseline), "baseline_commit": revision(baseline),
                  "current_repo": str(repo), "current_commit": revision(repo),
                  "runaway_guard_home": str(guard_home),
                  "runaway_guard_commit": revision(guard_home),
                  "runs_per_concurrency_per_side": args.runs,
                  "baseline": baseline_results, "current": current_results}
        exact_baseline, exact_current = [], []
        for r in range(1, args.exact_burst_runs + 1):
            first_repo, first_label = (baseline, "baseline") if r % 2 else (repo, "current")
            second_repo, second_label = (repo, "current") if r % 2 else (baseline, "baseline")
            print(f"[{first_label}] exact burst Muse20+Hermes4 run={r}/{args.exact_burst_runs}", flush=True)
            a = run_case(first_repo, 24, r, mix={"muse": 20, "hermes": 4}, workload_name="muse-code20-hermes4", meta_client_limit=args.meta_client_limit, global_limit=args.global_limit, client_limit=args.client_limit, model_initial=args.model_initial, model_ceiling=args.model_ceiling)
            print(f"[{second_label}] exact burst Muse20+Hermes4 run={r}/{args.exact_burst_runs}", flush=True)
            b = run_case(second_repo, 24, r, mix={"muse": 20, "hermes": 4}, workload_name="muse-code20-hermes4", meta_client_limit=args.meta_client_limit, global_limit=args.global_limit, client_limit=args.client_limit, model_initial=args.model_initial, model_ceiling=args.model_ceiling)
            (exact_baseline if first_label == "baseline" else exact_current).append(a)
            (exact_baseline if second_label == "baseline" else exact_current).append(b)
        result["exact_burst"] = {"baseline": exact_baseline, "current": exact_current,
                                  "workload": "20 simultaneous Muse client requests using model muse-code plus 4 concurrent Hermes requests"}
        candidate_cases = current_results + exact_current
        baseline_cases = baseline_results + exact_baseline
        result["shared_policy_assertions"] = {
            "candidate_shared_ceiling_matches_meta": all(
                x["effective_policy"]["shared_budget_max_per_client"] == args.meta_client_limit
                for x in candidate_cases
            ),
            "baseline_shared_ceiling_remains_base4": all(
                x["effective_policy"]["shared_budget_max_per_client"] == 4
                for x in baseline_cases
            ),
        }
        if not all(result["shared_policy_assertions"].values()):
            raise AssertionError(f"shared client policy not as qualified: {result['shared_policy_assertions']}")
    else:
        result = {"repo": str(repo), "repo_commit": revision(repo),
                  "runaway_guard_home": str(guard_home),
                  "runaway_guard_commit": revision(guard_home),
                  "runs_per_concurrency": args.runs,
                  "limits": {
                      "global": args.global_limit,
                      "client": args.client_limit,
                      "meta_client": args.meta_client_limit,
                      "model_initial": args.model_initial,
                      "model_ceiling": args.model_ceiling,
                  },
                  "results": run_matrix(
                      repo, concurrencies, args.runs, args.label,
                      global_limit=args.global_limit,
                      client_limit=args.client_limit,
                      model_initial=args.model_initial,
                      model_ceiling=args.model_ceiling,
                      meta_client_limit=args.meta_client_limit)}
    result["timestamp_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    result["methodology"] = {
        "provider": "deterministic loopback HTTP/SSE mock; 25ms first-event delay; three terminal-valid SSE frames",
        "clients": "four synthetic authenticated clients with Muse, Hermes, HarvardCodex and Codex request shapes; attributed separately",
        "runaway_guard": f"pinned shared checkout at {guard_home}; per-wave discovery source recorded",
        "gateway": "actual GatewayHandler from --repo, served on loopback",
        "limits": f"base global={args.global_limit}, base client={args.client_limit}, META scoped/shared client={args.meta_client_limit}, adaptive per-model initial={args.model_initial} and absolute ceiling={args.model_ceiling}, queue=64, per-client queue=32, admission deadline=3s; production shared admission builder; retries disabled",
        "goodput": "requests with HTTP 200 and both finish_reason=stop and [DONE], divided by barrier-to-last-client-completion seconds",
        "memory": "sampled process RSS every 5ms during each wave; includes harness and gateway",
    }
    encoded = json.dumps(result, indent=2, sort_keys=True)
    if args.output:
        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(encoded + "\n", encoding="utf-8")
    print(encoded)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
