#!/usr/bin/env python3
"""Synthetic two-model admission-cap qualification from bounded local evidence.

The run uses only request timestamps and numeric successful service/usage
measurements from a JSONL gateway log. It never reads request/response bodies,
contacts providers, changes gateway state, or persists extracted samples.

Example::

    python3 benchmarks/qualify_staging_model_caps.py \
      --log ~/.local/state/locus/gateway-requests.jsonl \
      --start 2026-11-09T19:00:00-06:00 --end 2026-11-09T20:38:00-06:00

Service times and output-token counts are resampled from successful staging
requests with a fixed seed. Arrival times are replayed exactly from the same
window for every cap. The model caps never sum above the configured provider
limit in the default 1/2/4/8 sweep; global and provider limits remain fixed.
Results are synthetic evidence and do not qualify live provider behavior.
"""
from __future__ import annotations

import argparse
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timezone
import heapq
import json
import math
from pathlib import Path
import random
import sys
from typing import Any
from zoneinfo import ZoneInfo


MODELS = ("deepseek-v4.1-flash", "minimax-m3.1-flash")
STAGING_PROVIDER = "freeinference_staging"
CHICAGO = ZoneInfo("America/Chicago")


@dataclass(frozen=True)
class Sample:
    timestamp: float
    service_seconds: float
    output_tokens: int | None


@dataclass
class Job:
    index: int
    model: str
    arrival: float
    service_seconds: float
    output_tokens: int | None
    state: str = "new"


def _parse_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=CHICAGO)
    return parsed.astimezone(timezone.utc)


def _percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    ordered = sorted(float(v) for v in values)
    rank = max(0.0, min(1.0, p)) * (len(ordered) - 1)
    lo = int(rank)
    hi = min(lo + 1, len(ordered) - 1)
    return round(ordered[lo] + (ordered[hi] - ordered[lo]) * (rank - lo), 3)


def load_trace(path: Path, start: datetime, end: datetime):
    """Return exact arrival timestamps and numeric successful service samples."""
    arrivals: dict[str, list[float]] = {model: [] for model in MODELS}
    services: dict[str, list[Sample]] = {model: [] for model in MODELS}
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            try:
                record = json.loads(line)
            except (json.JSONDecodeError, TypeError):
                continue
            if not isinstance(record, dict) or record.get("provider_id") != STAGING_PROVIDER:
                continue
            model = record.get("resolved_model") or record.get("model")
            if model not in arrivals:
                continue
            raw_time = record.get("timestamp_started")
            if not isinstance(raw_time, (int, float)) or isinstance(raw_time, bool):
                continue
            timestamp = float(raw_time)
            if not start.timestamp() <= timestamp < end.timestamp():
                continue
            arrivals[model].append(timestamp)
            if record.get("final_gateway_outcome") != "success":
                continue
            service_ms = record.get("upstream_service_ms")
            if (isinstance(service_ms, (int, float)) and not isinstance(service_ms, bool)
                    and service_ms > 0):
                tokens = record.get("actual_output_tokens")
                if not isinstance(tokens, int) or isinstance(tokens, bool) or tokens < 0:
                    tokens = None
                services[model].append(Sample(timestamp, service_ms / 1000.0, tokens))
    for model in MODELS:
        arrivals[model].sort()
    if any(not arrivals[model] for model in MODELS):
        raise ValueError("the selected window must contain requests for both staging models")
    if any(not services[model] for model in MODELS):
        raise ValueError("the selected window must contain successful numeric service evidence for both models")
    return arrivals, services


def _dispatch(job: Job, now: float, model_active: dict[str, int],
              active_total: int,
              events: list[tuple[float, int, int, Job]], sequence: int):
    job.state = "active"
    model_active[job.model] += 1
    sequence += 1
    heapq.heappush(events, (now + job.service_seconds, 1, sequence, job))
    return active_total + 1, sequence


def simulate(arrivals: dict[str, list[float]], services: dict[str, list[Sample]],
             *, model_cap: int, queue_wait_seconds: float,
             provider_limit: int, global_limit: int, seed: int,
             window_seconds: float) -> dict[str, Any]:
    """Replay exact arrivals with FCFS model queues and shared execution caps."""
    if not math.isfinite(queue_wait_seconds) or queue_wait_seconds <= 0:
        raise ValueError("queue wait must be finite and positive")
    if not math.isfinite(window_seconds) or window_seconds <= 0:
        raise ValueError("window duration must be finite and positive")
    if provider_limit <= 0 or global_limit <= 0 or model_cap <= 0:
        raise ValueError("capacity limits must be positive")
    if 2 * model_cap > provider_limit or provider_limit > global_limit:
        raise ValueError("two model caps must fit within provider limit, which must fit global limit")

    # Preassign empirical service/usage draws once so every cap sees the same
    # per-request potential service sample. No model payload is retained.
    jobs: list[Job] = []
    base = min(min(values) for values in arrivals.values())
    if not math.isfinite(base) or any(
        not math.isfinite(float(timestamp))
        for values in arrivals.values() for timestamp in values
    ):
        raise ValueError("arrival timestamps must be finite")
    for model_index, model in enumerate(MODELS):
        rng = random.Random(seed + model_index * 1009)
        pool = services[model]
        if not pool or any(
            not math.isfinite(sample.service_seconds) or sample.service_seconds <= 0
            for sample in pool
        ):
            raise ValueError("service samples must be nonempty, finite, and positive")
        for arrival in arrivals[model]:
            sample = pool[rng.randrange(len(pool))]
            jobs.append(Job(len(jobs), model, arrival - base,
                            sample.service_seconds, sample.output_tokens))
    jobs.sort(key=lambda job: (job.arrival, job.index))

    events: list[tuple[float, int, int, Job]] = []
    sequence = 0
    for job in jobs:
        sequence += 1
        heapq.heappush(events, (job.arrival, 2, sequence, job))

    waiting: dict[str, deque[Job]] = {model: deque() for model in MODELS}
    model_active = {model: 0 for model in MODELS}
    active_total = 0
    completed: dict[str, list[Job]] = defaultdict(list)
    timed_out: dict[str, list[Job]] = defaultdict(list)
    queue_waits: dict[str, list[float]] = defaultdict(list)
    completion_latencies: dict[str, list[float]] = defaultdict(list)

    def fill_capacity(now: float) -> None:
        nonlocal active_total, sequence
        while active_total < provider_limit and active_total < global_limit:
            candidates = []
            for candidate_model in MODELS:
                queue = waiting[candidate_model]
                while queue and queue[0].state != "queued":
                    queue.popleft()
                if model_active[candidate_model] < model_cap and queue:
                    candidates.append(queue[0])
            if not candidates:
                return
            job = min(candidates, key=lambda item: (item.arrival, item.index))
            waiting[job.model].popleft()
            if now >= job.arrival + queue_wait_seconds:
                job.state = "timed_out"
                timed_out[job.model].append(job)
                queue_waits[job.model].append(queue_wait_seconds)
                continue
            queue_waits[job.model].append(now - job.arrival)
            active_total, sequence = _dispatch(
                job, now, model_active, active_total, events, sequence)

    while events:
        now, kind, _, job = heapq.heappop(events)
        if kind == 0:  # queue deadline; wins ties with a provider completion
            if job.state == "queued":
                job.state = "timed_out"
                timed_out[job.model].append(job)
                queue_waits[job.model].append(queue_wait_seconds)
                fill_capacity(now)
        elif kind == 1:  # service completed
            if job.state != "active":
                continue
            job.state = "completed"
            active_total -= 1
            model_active[job.model] -= 1
            completed[job.model].append(job)
            completion_latencies[job.model].append(
                now - job.arrival)
            fill_capacity(now)
        else:  # arrival
            if model_active[job.model] < model_cap and not waiting[job.model] \
                    and active_total < min(provider_limit, global_limit):
                queue_waits[job.model].append(0.0)
                active_total, sequence = _dispatch(
                    job, now, model_active, active_total, events, sequence)
            else:
                job.state = "queued"
                waiting[job.model].append(job)
                sequence += 1
                heapq.heappush(events, (
                    now + queue_wait_seconds, 0, sequence, job))
                fill_capacity(now)

    metrics = {}
    for model in MODELS:
        done = completed[model]
        timed = timed_out[model]
        total = len(arrivals[model])
        token_evidence = [job.output_tokens for job in done
                          if job.output_tokens is not None]
        tokens = sum(token_evidence)
        metrics[model] = {
            "requests": total,
            "completed": len(done),
            "queue_timeouts": len(timed),
            "queue_timeout_rate": round(len(timed) / total, 4) if total else 0.0,
            # All arrivals are drained to completion. Denominator remains the
            # input arrival-window duration, not the longer drain makespan.
            "completed_per_arrival_window_second": round(len(done) / window_seconds, 4),
            "successful_output_tokens": tokens,
            "completed_with_output_token_evidence": len(token_evidence),
            "successful_output_tokens_per_second": round(tokens / window_seconds, 3),
            "queue_wait_seconds": {
                "p50": _percentile(queue_waits[model], .50),
                "p95": _percentile(queue_waits[model], .95),
            },
            "end_to_end_seconds_completed": {
                "p50": _percentile(completion_latencies[model], .50),
                "p95": _percentile(completion_latencies[model], .95),
            },
            "upstream_service_seconds_completed": {
                "p50": _percentile([job.service_seconds for job in done], .50),
                "p95": _percentile([job.service_seconds for job in done], .95),
            },
        }
    return metrics


def qualify(args: argparse.Namespace) -> dict[str, Any]:
    start, end = _parse_time(args.start), _parse_time(args.end)
    if end <= start:
        raise ValueError("end must be after start")
    window_seconds = (end - start).total_seconds()
    arrivals, service_samples = load_trace(args.log, start, end)
    arrival_summary = {}
    input_service_summary = {}
    for model in MODELS:
        arrival_summary[model] = {
            "requests": len(arrivals[model]),
            "arrival_rate_per_minute": round(len(arrivals[model]) * 60 / window_seconds, 3),
        }
        input_service_summary[model] = {
            "successful_samples": len(service_samples[model]),
            "service_p50_seconds": _percentile(
                [sample.service_seconds for sample in service_samples[model]], .5),
            "service_p95_seconds": _percentile(
                [sample.service_seconds for sample in service_samples[model]], .95),
        }
    runs = []
    for cap in args.caps:
        runs.append({
            "model_cap_each": cap,
            "results": simulate(
                arrivals, service_samples, model_cap=cap,
                queue_wait_seconds=args.queue_wait_seconds,
                provider_limit=args.provider_limit,
                global_limit=args.global_limit, seed=args.seed,
                window_seconds=window_seconds),
        })
    return {
        "evidence_class": "synthetic_empirical_resampling",
        "live_provider_qualified": False,
        "window_cst": {"start": start.astimezone(CHICAGO).isoformat(),
                       "end": end.astimezone(CHICAGO).isoformat()},
        "window_seconds": window_seconds,
        "arrival_trace": arrival_summary,
        "empirical_service_samples": input_service_summary,
        "fixed_limits": {
            "provider": args.provider_limit,
            "global": args.global_limit,
            "queue_wait_seconds": args.queue_wait_seconds,
        },
        "seed": args.seed,
        "runs": runs,
        "method": (
            "Exact request arrival timestamps; successful upstream service and "
            "actual output-token counts resampled with a fixed seed; independent "
            "FCFS model queues; timeout applies before dispatch; all runs use "
            "the same per-request potential service draws. Results are a "
            "fixed-service queueing sensitivity analysis, not a prediction of "
            "live throughput or an optimal cap: provider service degradation "
            "at higher concurrency, provider errors, disconnects, and uncertain "
            "transport outcomes are not modeled. All arrivals are drained; "
            "completion rates use the arrival-window duration."
        ),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log", type=Path,
                        default=Path.home() / ".local/state/locus/gateway-requests.jsonl")
    parser.add_argument("--start", required=True,
                        help="window start as ISO-8601; naive timestamps mean America/Chicago")
    parser.add_argument("--end", required=True,
                        help="window end as ISO-8601; naive timestamps mean America/Chicago")
    parser.add_argument("--caps", default="1,2,4,8",
                        help="comma-separated per-model cap sweep")
    parser.add_argument("--queue-wait-seconds", type=float, default=25.0)
    parser.add_argument("--provider-limit", type=int, default=18)
    parser.add_argument("--global-limit", type=int, default=24)
    parser.add_argument("--seed", type=int, default=1729)
    args = parser.parse_args(argv)
    try:
        args.caps = [int(value) for value in args.caps.split(",")]
        if not args.caps or any(cap <= 0 for cap in args.caps):
            raise ValueError("caps must be positive integers")
        result = qualify(args)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
