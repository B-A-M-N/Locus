#!/usr/bin/env python3
"""Offline analysis of gateway telemetry: release comparison, output stratification, and cache efficiency.

Analyzes ~/.local/state/locus/gateway-requests.jsonl across all logged requests.
Safe and read-only: does not make any network requests or modify any files.

Features:
- Automatic chronological release comparisons (e.g. penultimate d33d2ea vs ultimate 83fd4234)
- Output-token-size stratification (<1.5K, 1.5K-4K, 4K-8K, 8K-15K, 15K+)
- Normalized generation throughput (output tokens per generation second, excluding TTFT/first-event latency)
- First-event latency and gateway pre-admission preparation vs upstream service time
- Diagnostic separation of telemetry admission events from actual inference requests
- Accurate admission queue incidence (entered_queue flag) and queue wait durations
- Separation of drain-window errors (GATEWAY_DRAINING) from ordinary inference reliability
- Diagnostic transport analysis of UPSTREAM_OUTCOME_UNCERTAIN failures (including downstream cancellations)
- Cache efficiency (hit rate, cached input tokens, cache ratio)
- Provider / account / model / endpoint breakdowns

Usage:
    python3 benchmarks/analyze_telemetry.py
    python3 benchmarks/analyze_telemetry.py /path/to/gateway-requests.jsonl
    python3 benchmarks/analyze_telemetry.py --releases d33d2ea8 83fd4234
    python3 benchmarks/analyze_telemetry.py --model minimax-m3.1-flash
"""
from __future__ import annotations

import argparse
import collections
import json
import math
import os
import statistics
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Counter, Dict, List, Optional, Sequence, Tuple

DEFAULT_LOG_PATH = Path.home() / ".local" / "state" / "locus" / "gateway-requests.jsonl"

OUTPUT_BUCKETS = (
    ("< 1,500", 0, 1500),
    ("1,500–4,000", 1500, 4000),
    ("4,000–8,000", 4000, 8000),
    ("8,000–15,000", 8000, 15000),
    ("15,000+", 15000, float("inf")),
)


def classify_output_bucket(tok: int) -> str:
    if tok <= 0:
        return "< 1,500"
    for label, low, high in OUTPUT_BUCKETS:
        if low <= tok < high:
            return label
    return "15,000+"


def p50(vals: Sequence[float]) -> float:
    if not vals:
        return 0.0
    return float(statistics.median(vals))


def p95(vals: Sequence[float]) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = int(len(s) * 0.95)
    return float(s[min(idx, len(s) - 1)])


@dataclass
class TelemetryRecord:
    commit: str
    timestamp: float
    model: str
    provider: str
    account: str
    client: str
    endpoint: str
    http_status: int
    duration_ms: float
    upstream_service_ms: float
    prep_ms: float
    admission_wait_ms: float
    entered_queue: Optional[bool]
    queue_wait_ms: float
    ttft_ms: Optional[float]
    input_tokens: int
    output_tokens: int
    cached_tokens: int
    cache_ratio: float
    cache_state: str
    error_code: str
    is_drain: bool
    is_uncertain: bool
    cancellation_cause: str
    downstream_outcome: str
    delivery_evidence: str
    transport_phase: str
    transport_category: str

    @property
    def generation_ms(self) -> Optional[float]:
        if self.ttft_ms is not None and self.ttft_ms > 0 and self.upstream_service_ms >= self.ttft_ms:
            return self.upstream_service_ms - self.ttft_ms
        return None

    @property
    def generation_tok_per_sec(self) -> Optional[float]:
        gen = self.generation_ms
        if self.http_status == 200 and self.output_tokens > 0 and gen is not None and gen > 0:
            return self.output_tokens / (gen / 1000.0)
        return None

    @classmethod
    def from_dict(cls, r: Dict[str, Any]) -> "TelemetryRecord":
        c = (r.get("build_commit") or "unknown")[:8]
        ts = float(r.get("timestamp_started") or 0.0)
        m = str(r.get("model") or r.get("resolved_model") or "unknown")
        provider = str(r.get("provider_id") or r.get("served_provider") or "")
        account = ""
        phys = r.get("physical_attempts")
        pa0 = phys[0] if (isinstance(phys, list) and phys and isinstance(phys[0], dict)) else {}
        if pa0:
            account = str(pa0.get("account") or "")
            if not provider:
                provider = str(pa0.get("provider") or "")

        client = str(r.get("client") or "")
        endpoint = str(r.get("endpoint") or "")
        status = int(r.get("http_status") or 0)
        dur = float(r.get("duration_ms") or 0.0)
        up_ms = float(r.get("upstream_service_ms") or 0.0)
        prep = float(r.get("proxy_entry_to_admission_ms") or 0.0)
        adm_wait = float(r.get("admission_wait_ms") or 0.0)

        raw_eq = r.get("entered_queue")
        entered_queue = bool(raw_eq) if isinstance(raw_eq, bool) else None
        q_wait = float(r.get("queue_wait_ms") or 0.0)

        raw_ttft = r.get("first_event_latency_ms")
        if (not isinstance(raw_ttft, bool)
                and isinstance(raw_ttft, (int, float))
                and math.isfinite(raw_ttft)
                and raw_ttft > 0):
            ttft: Optional[float] = float(raw_ttft)
        else:
            ttft = None

        inp = int(r.get("actual_input_tokens") if r.get("actual_input_tokens", -1) >= 0 else (r.get("input_tokens") or 0))
        outp = int(r.get("actual_output_tokens") if r.get("actual_output_tokens", -1) >= 0 else (r.get("output_tokens") or 0))
        cached = int(r.get("cached_input_tokens") if r.get("cached_input_tokens", -1) >= 0 else (r.get("cache_read_tokens") or 0))
        ratio = float(r.get("cache_ratio") if r.get("cache_ratio", -1.0) >= 0 else 0.0)
        cstate = str(r.get("cache_observation_state") or "absent")

        err = str(r.get("gateway_error_code") or r.get("error") or "")
        outcome = str(r.get("upstream_outcome") or r.get("final_gateway_outcome") or "")
        is_drain = (err == "GATEWAY_DRAINING" or outcome == "GATEWAY_DRAINING" or r.get("queue_rejection_reason") == "gateway_draining")
        is_uncert = ("uncertain" in outcome.lower() or "uncertain" in err.lower() or (status == 504 and "UNCERTAIN" in err))

        canc_cause = str(r.get("cancellation_cause") or "")
        down_outcome = str(r.get("downstream_outcome") or "")
        deliv_evid = str(r.get("delivery_evidence") or "")

        t_diag = pa0.get("transport_diagnostic") if isinstance(pa0.get("transport_diagnostic"), dict) else {}
        t_phase = str(pa0.get("transport_failure_phase") or t_diag.get("phase") or r.get("timeout_phase") or "")
        t_cat = str(t_diag.get("category") or pa0.get("error") or "")

        return cls(
            commit=c, timestamp=ts, model=m, provider=provider, account=account, client=client,
            endpoint=endpoint, http_status=status, duration_ms=dur, upstream_service_ms=up_ms,
            prep_ms=prep, admission_wait_ms=adm_wait, entered_queue=entered_queue,
            queue_wait_ms=q_wait, ttft_ms=ttft, input_tokens=inp,
            output_tokens=outp, cached_tokens=cached, cache_ratio=ratio, cache_state=cstate,
            error_code=err, is_drain=is_drain, is_uncertain=is_uncert,
            cancellation_cause=canc_cause, downstream_outcome=down_outcome,
            delivery_evidence=deliv_evid, transport_phase=t_phase,
            transport_category=t_cat)


def categorize_uncertain_outcome(r: TelemetryRecord) -> str:
    """Categorize uncertain transport outcomes distinguishing downstream disconnects."""
    if (r.cancellation_cause == "client_disconnected"
            or r.downstream_outcome == "disconnected"
            or "downstream_disconnected" in r.delivery_evidence
            or "cancelled by downstream" in r.error_code):
        detail = r.cancellation_cause or "client_disconnected"
        return f"downstream_disconnect ({detail})"
    phase = r.transport_phase or "unknown"
    cat = r.transport_category or r.error_code or "unknown"
    return f"{phase} ({cat})"


def load_telemetry_dataset(path: Path) -> Tuple[List[TelemetryRecord], List[Dict[str, Any]]]:
    """Load telemetry file, cleanly separating actual requests from diagnostic event records."""
    records: List[TelemetryRecord] = []
    events: List[Dict[str, Any]] = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                data = json.loads(line)
            except Exception:
                continue
            if not isinstance(data, dict):
                continue
            if "event_type" in data or not data.get("timestamp_started"):
                events.append(data)
            else:
                records.append(TelemetryRecord.from_dict(data))
    return records, events


def load_telemetry(path: Path) -> List[TelemetryRecord]:
    """Load telemetry requests, filtering out non-request event records."""
    records, _ = load_telemetry_dataset(path)
    return records


def print_comparison_table(rel1_name: str, rel1_recs: List[TelemetryRecord],
                           rel2_name: str, rel2_recs: List[TelemetryRecord],
                           label: str = "Metric") -> None:
    s1 = [r for r in rel1_recs if r.http_status == 200]
    s2 = [r for r in rel2_recs if r.http_status == 200]

    ttft1 = [r.ttft_ms for r in s1 if r.ttft_ms is not None and r.ttft_ms > 0]
    ttft2 = [r.ttft_ms for r in s2 if r.ttft_ms is not None and r.ttft_ms > 0]
    ttft1_str = f"{p50(ttft1)/1000.0:.2f}s" if ttft1 else "N/A"
    ttft2_str = f"{p50(ttft2)/1000.0:.2f}s" if ttft2 else "N/A"
    ttft_ratio = f"{p50(ttft2) / max(0.001, p50(ttft1)):.2f}x" if (ttft1 and ttft2) else "-"

    rows = [
        ("Total Requests", f"{len(rel1_recs):,}", f"{len(rel2_recs):,}", "-"),
        ("Successful (200 OK)", f"{len(s1):,}", f"{len(s2):,}", "-"),
        ("Median Duration (p50)", f"{p50([r.duration_ms for r in s1])/1000.0:.2f}s", f"{p50([r.duration_ms for r in s2])/1000.0:.2f}s",
         f"{p50([r.duration_ms for r in s2]) / max(0.001, p50([r.duration_ms for r in s1])):.2f}x"),
        ("Median Upstream Duration (p50)", f"{p50([r.upstream_service_ms for r in s1])/1000.0:.2f}s", f"{p50([r.upstream_service_ms for r in s2])/1000.0:.2f}s",
         f"{p50([r.upstream_service_ms for r in s2]) / max(0.001, p50([r.upstream_service_ms for r in s1])):.2f}x"),
        ("Median First-Event Latency (p50)", ttft1_str, ttft2_str, ttft_ratio),
        ("Median Pre-Admission Prep", f"{p50([r.prep_ms for r in s1]):.1f}ms", f"{p50([r.prep_ms for r in s2]):.1f}ms",
         f"{p50([r.prep_ms for r in s2]) / max(0.001, p50([r.prep_ms for r in s1])):.2f}x"),
        ("Median Admission Wait", f"{p50([r.admission_wait_ms for r in s1]):.2f}ms", f"{p50([r.admission_wait_ms for r in s2]):.2f}ms",
         f"{p50([r.admission_wait_ms for r in s2]) / max(0.001, p50([r.admission_wait_ms for r in s1])):.2f}x"),
        ("Median Output Tokens", f"{p50([r.output_tokens for r in s1]):,.0f}", f"{p50([r.output_tokens for r in s2]):,.0f}",
         f"{p50([r.output_tokens for r in s2]) / max(1.0, p50([r.output_tokens for r in s1])):.1f}x"),
        ("Median Input Tokens", f"{p50([r.input_tokens for r in s1]):,.0f}", f"{p50([r.input_tokens for r in s2]):,.0f}",
         f"{p50([r.input_tokens for r in s2]) / max(1.0, p50([r.input_tokens for r in s1])):.2f}x"),
        ("Median Cached Input Tokens", f"{p50([r.cached_tokens for r in s1 if r.cached_tokens > 0]):,.0f}", f"{p50([r.cached_tokens for r in s2 if r.cached_tokens > 0]):,.0f}", "-"),
        ("Median Cache-Read Ratio", f"{p50([r.cache_ratio for r in s1 if r.cache_ratio > 0])*100.0:.1f}%", f"{p50([r.cache_ratio for r in s2 if r.cache_ratio > 0])*100.0:.1f}%", "-"),
    ]

    print(f"\n{label}")
    print("=" * 80)
    print(f"{'Metric':<36} | {rel1_name:<16} | {rel2_name:<16} | {'Ratio':<8}")
    print("-" * 80)
    for m_label, v1, v2, ratio in rows:
        print(f"{m_label:<36} | {v1:<16} | {v2:<16} | {ratio:<8}")


def print_stratified_throughput(rel1_name: str, rel1_recs: List[TelemetryRecord],
                                rel2_name: str, rel2_recs: List[TelemetryRecord]) -> None:
    s1 = [r for r in rel1_recs if r.http_status == 200 and r.output_tokens > 0]
    s2 = [r for r in rel2_recs if r.http_status == 200 and r.output_tokens > 0]

    print(f"\nNormalized Throughput Stratified by Output Size (excl. TTFT / first event)")
    print("=" * 95)
    print(f"{'Output Token Bucket':<24} | {rel1_name + ' Tok/s':<18} | {rel2_name + ' Tok/s':<18} | {'Pre/Post Samples':<18} | {'Ratio':<8}")
    print("-" * 95)

    for label, low, high in OUTPUT_BUCKETS:
        b1 = [r for r in s1 if low <= r.output_tokens < high and r.generation_tok_per_sec is not None]
        b2 = [r for r in s2 if low <= r.output_tokens < high and r.generation_tok_per_sec is not None]
        t1 = f"{p50([r.generation_tok_per_sec for r in b1]):.0f} tok/s" if b1 else "N/A"
        t2 = f"{p50([r.generation_tok_per_sec for r in b2]):.0f} tok/s" if b2 else "N/A"
        samples = f"{len(b1)} / {len(b2)}"
        if b1 and b2:
            rat = f"{p50([r.generation_tok_per_sec for r in b2]) / max(0.001, p50([r.generation_tok_per_sec for r in b1])):.2f}x"
        else:
            rat = "-"
        print(f"{label:<24} | {t1:<18} | {t2:<18} | {samples:<18} | {rat:<8}")

    # Combined 4k-15k
    c1 = [r for r in s1 if 4000 <= r.output_tokens < 15000 and r.generation_tok_per_sec is not None]
    c2 = [r for r in s2 if 4000 <= r.output_tokens < 15000 and r.generation_tok_per_sec is not None]
    t1_c = f"{p50([r.generation_tok_per_sec for r in c1]):.0f} tok/s" if c1 else "N/A"
    t2_c = f"{p50([r.generation_tok_per_sec for r in c2]):.0f} tok/s" if c2 else "N/A"
    rat_c = f"{p50([r.generation_tok_per_sec for r in c2]) / max(0.001, p50([r.generation_tok_per_sec for r in c1])):.2f}x" if (c1 and c2) else "-"
    print("-" * 95)
    print(f"{'Combined 4,000–15,000':<24} | {t1_c:<18} | {t2_c:<18} | {f'{len(c1)} / {len(c2)}':<18} | {rat_c:<8}")


def analyze(log_path: Path, filter_model: Optional[str] = None,
            releases: Optional[Tuple[str, str]] = None) -> None:
    if not log_path.exists():
        print(f"Error: telemetry file not found at {log_path}", file=sys.stderr)
        sys.exit(1)

    print("=" * 95)
    print(f"LOCUS TELEMETRY & CUTOVER PERFORMANCE INVESTIGATION")
    print(f"Source: {log_path}")
    print("=" * 95)

    all_records, all_events = load_telemetry_dataset(log_path)
    total_parsed = len(all_records) + len(all_events)
    print(f"Total Rows Parsed: {total_parsed:,} (Requests: {len(all_records):,}, Admission Events: {len(all_events):,})")

    # Group request records by release commit
    by_commit: Dict[str, List[TelemetryRecord]] = collections.defaultdict(list)
    for r in all_records:
        by_commit[r.commit].append(r)

    # Sort releases chronologically by earliest timestamp
    release_timestamps: Dict[str, Tuple[float, float]] = {}
    for commit, recs in by_commit.items():
        valid_ts = [r.timestamp for r in recs if r.timestamp > 0]
        earliest = min(valid_ts) if valid_ts else 0.0
        latest = max(valid_ts) if valid_ts else 0.0
        release_timestamps[commit] = (earliest, latest)

    sorted_releases = sorted(
        by_commit.keys(),
        key=lambda c: release_timestamps[c][0]
    )

    print("\nRecorded Releases (Chronological):")
    for commit in sorted_releases:
        recs = by_commit[commit]
        earliest, _ = release_timestamps[commit]
        earliest_dt = (
            datetime.fromtimestamp(earliest, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
            if earliest > 0 else "unknown"
        )
        print(f"  Release {commit}: {len(recs):,} requests (first observed: {earliest_dt})")

    # Determine releases to compare
    if releases and len(releases) == 2:
        rel1, rel2 = releases
    else:
        valid_chronological = [c for c in sorted_releases if c != "unknown" and len(by_commit[c]) > 0]
        if len(valid_chronological) >= 2:
            rel1, rel2 = valid_chronological[-2], valid_chronological[-1]
        elif len(valid_chronological) == 1:
            rel1, rel2 = valid_chronological[0], valid_chronological[0]
        else:
            rel1, rel2 = None, None

    # Model filter
    records_to_analyze = all_records
    if filter_model:
        records_to_analyze = [r for r in all_records if r.model == filter_model]
        print(f"\nFiltered to Model: {filter_model} ({len(records_to_analyze):,} requests)")

    if rel1 and rel2:
        recs1 = [r for r in records_to_analyze if r.commit.startswith(rel1)]
        recs2 = [r for r in records_to_analyze if r.commit.startswith(rel2)]
        print_comparison_table(f"Before ({rel1})", recs1, f"After ({rel2})", recs2,
                               label=f"Release Cutover Comparison ({rel1} -> {rel2})")
        print_stratified_throughput(f"Before ({rel1})", recs1, f"After ({rel2})", recs2)

        # Operational Reliability and Cutover Drains
        drain2 = sum(1 for r in recs2 if r.is_drain)
        uncert2 = [r for r in recs2 if r.is_uncertain]
        print("\nOperational Reliability & Cutover Incident Analysis:")
        print("=" * 80)
        print(f"  Release {rel2} Drain-Window Events (GATEWAY_DRAINING): {drain2}")
        print(f"  Release {rel2} Uncertain Transport Outcomes: {len(uncert2)}")
        if uncert2:
            print("  Phase & Category Breakdown for Uncertain Outcomes:")
            phases = collections.Counter(categorize_uncertain_outcome(r) for r in uncert2)
            for p, cnt in phases.most_common():
                print(f"    - {p}: {cnt}")

    # Model Summary Table
    models: Dict[str, Dict[str, Any]] = collections.defaultdict(lambda: {
        "total": 0, "s200": 0, "q_count": 0, "q_waits": [], "durs": [], "hits": 0,
    })
    for r in records_to_analyze:
        d = models[r.model]
        d["total"] += 1
        if r.http_status == 200:
            d["s200"] += 1
            d["durs"].append(r.duration_ms)
        if r.entered_queue is True:
            d["q_count"] += 1
            if r.queue_wait_ms > 0:
                d["q_waits"].append(r.queue_wait_ms)
        if r.cache_state == "HIT":
            d["hits"] += 1

    print("\n" + "=" * 105)
    print(f"{'Model':<26} | {'Total':<6} | {'200s':<6} | {'Queued':<6} | {'QWait p50(ms)':<13} | {'Dur p50(ms)':<11} | {'Dur p95(ms)':<11} | {'Hit%':<6}")
    print("-" * 105)
    for m, d in sorted(models.items(), key=lambda x: x[1]["total"], reverse=True):
        tot = d["total"]
        s200 = d["s200"]
        qc = d["q_count"]
        qp50 = p50(d["q_waits"]) if d["q_waits"] else 0.0
        dp50 = p50(d["durs"])
        dp95 = p95(d["durs"])
        hit_pct = (d["hits"] / tot * 100.0) if tot else 0.0
        print(f"{m:<26} | {tot:<6} | {s200:<6} | {qc:<6} | {qp50:<13.1f} | {dp50:<11.1f} | {dp95:<11.1f} | {hit_pct:<5.1f}%")


def main() -> None:
    parser = argparse.ArgumentParser(description="Locus Telemetry Cutover and Throughput Analysis")
    parser.add_argument("log_path", nargs="?", default=str(DEFAULT_LOG_PATH), help="Path to gateway-requests.jsonl")
    parser.add_argument("--model", "-m", default=None, help="Filter to specific model (e.g. minimax-m3.1-flash)")
    parser.add_argument("--releases", "-r", nargs=2, default=None, help="Specify two release commit prefixes to compare")
    args = parser.parse_args()

    analyze(Path(args.log_path), filter_model=args.model,
            releases=tuple(args.releases) if args.releases else None)


if __name__ == "__main__":
    main()
