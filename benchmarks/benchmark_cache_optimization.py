#!/usr/bin/env python3
"""Comparative 5-configuration synthetic benchmark for LOC-R29 v2 cache orchestration.

Evidence class: SYNTHETIC LONG-CONTEXT AGENT WORKLOAD SIMULATION.
Does NOT contact any live provider or prove real-provider latency/pricing.

Compares 5 configurations on an identical 30-turn coding-agent trace with
large build/test tool outputs, repeated file reads, and a transient queue
spike on the warm destination:
  1. baseline:             round-robin destination selection, raw tool outputs
  2. existing_locus:       successful-session stickiness, raw tool outputs
  3. pgm_inspired:         stable prefixes + deterministic tool shrinking + file dedup
  4. routewise_inspired:   comparative CacheLocalityStore + economic stickiness
  5. combined_locus_r29:   PGM context management + RouteWise locality & economics
"""
from __future__ import annotations

import argparse
from decimal import Decimal
import json
from pathlib import Path
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from gateway.context.client_contract import (
    ClientArtifactStore,
    compress_tool_output,
    deduplicate_file_read,
)
from gateway.router.cache_economics import (
    CacheOptimizationPolicy,
    CachePricingRates,
    compute_expected_inference_cost,
    evaluate_candidate_optimization,
    evaluate_migration_decision,
)
from gateway.router.cache_evidence import CacheDomain, CacheLocalityStore

# Illustrative per-token rates (USD/token: $0.15/M input, $0.003/M cache read, $0.60/M output)
_RATES = CachePricingRates(
    input_per_token=Decimal("0.00000015"),
    cache_read_per_token=Decimal("0.000000003"),
    output_per_token=Decimal("0.00000060"),
)


def _synthetic_tool_log(turn: int) -> str:
    lines = [f"[build step {i}] compiling module_{turn}_{i}.py ..." for i in range(120)]
    if turn % 5 == 0:
        lines.insert(60, f"ERROR: assertion failed in test_turn_{turn}.py:42")
    return "\n".join(lines)


def _synthetic_file_content() -> str:
    return "\n".join(f"def helper_{i}(x): return x + {i}" for i in range(200))


def _simulate(mode: str, turns: int = 30) -> dict[str, Any]:
    use_pgm = mode in {"pgm_inspired", "combined_locus_r29"}
    use_routewise = mode in {"routewise_inspired", "combined_locus_r29"}
    use_sticky = mode == "existing_locus"

    artifact_store = ClientArtifactStore()
    prior_reads: dict = {}
    locality_store = CacheLocalityStore()
    policy = CacheOptimizationPolicy(mode="active", objective="balanced", minimum_migration_benefit=0.10)

    context_tokens = 20_000  # System + tool schemas
    warm_dest: str | None = None
    dest_cached: dict[str, int] = {"dest-A": 0, "dest-B": 0}
    total_input = 0
    total_cached = 0
    total_uncached = 0
    total_cost = Decimal("0")
    total_ttft_ms = 0.0
    migrations = 0
    compression_tokens_saved = 0
    file_text = _synthetic_file_content()

    for t in range(1, turns + 1):
        # 1. Context construction (raw vs PGM-inspired shrinking & dedup)
        raw_tool = _synthetic_tool_log(t)
        raw_tool_tok = len(raw_tool) // 4
        if use_pgm:
            comp = compress_tool_output(
                raw_tool, store=artifact_store, principal_id="bench", workspace_id="ws-1", exit_code=1 if t % 5 == 0 else 0
            )
            turn_tool_tok = comp.retained_tokens
            compression_tokens_saved += max(0, raw_tool_tok - turn_tool_tok)
        else:
            turn_tool_tok = raw_tool_tok

        # Repeated file read every 3 turns
        raw_file_tok = len(file_text) // 4
        if t % 3 == 0:
            if use_pgm:
                rep, deduped, ref = deduplicate_file_read(
                    file_path="gateway/router/resolver.py",
                    content=file_text,
                    start_line=1,
                    end_line=200,
                    turn_number=t,
                    prior_reads=prior_reads,
                    active_context_min_turn=1,
                    store=artifact_store,
                    principal_id="bench",
                    workspace_id="ws-1",
                )
                if not deduped:
                    import hashlib
                    prior_reads[("ws-1", "gateway/router/resolver.py", 1, 200)] = (
                        hashlib.sha256(file_text.encode()).hexdigest(), t, ref
                    )
                turn_file_tok = len(rep) // 4
                compression_tokens_saved += max(0, raw_file_tok - turn_file_tok)
            else:
                turn_file_tok = raw_file_tok
        else:
            turn_file_tok = 0

        context_tokens += turn_tool_tok + turn_file_tok + 150

        # 2. Destination selection (dest-A has a mild 2s queue spike on turns 10-14)
        q_a = 2.0 if 10 <= t <= 14 else 0.1
        q_b = 0.1

        if mode == "baseline" or mode == "pgm_inspired":
            chosen = "dest-A" if t % 2 == 1 else "dest-B"
        elif use_sticky:
            chosen = warm_dest or "dest-A"
        else:
            # RouteWise comparative locality + economic stickiness
            preds = locality_store.predict_for_lineage(
                principal_id="bench",
                session_digest="sess-1",
                model_id="deepseek-v3",
                estimated_input_tokens=context_tokens,
            )
            pred_map = {p.domain.provider: p for p in preds}
            cands = {}
            for d, q in (("dest-A", q_a), ("dest-B", q_b)):
                p = pred_map.get(d)
                cands[d] = evaluate_candidate_optimization(
                    target_id=d,
                    input_tokens=context_tokens,
                    expected_output_tokens=300,
                    expected_reusable_tokens=p.expected_reusable_tokens if p else 0.0,
                    evidence_confidence=p.confidence if p else 0.0,
                    queue_seconds=q,
                    rates=_RATES,
                )
            if warm_dest is None:
                chosen = "dest-A"
            else:
                other = "dest-B" if warm_dest == "dest-A" else "dest-A"
                dec = evaluate_migration_decision(
                    current=cands[warm_dest],
                    proposed=cands[other],
                    current_target_eligible=True,
                    policy=policy,
                )
                chosen = other if dec.migrate else warm_dest

        if warm_dest is not None and chosen != warm_dest:
            migrations += 1
        warm_dest = chosen

        # 3. Simulated provider cache execution
        cached_reads = min(dest_cached[chosen], context_tokens - 150)
        uncached = max(0, context_tokens - cached_reads)
        dest_cached[chosen] = context_tokens
        queue_s = q_a if chosen == "dest-A" else q_b
        ttft_ms = (queue_s + (uncached / 4000.0)) * 1000.0
        cost = compute_expected_inference_cost(
            input_tokens=context_tokens,
            expected_cache_read_tokens=cached_reads,
            expected_output_tokens=300,
            rates=_RATES,
        ) or Decimal("0")

        total_input += context_tokens
        total_cached += cached_reads
        total_uncached += uncached
        total_cost += cost
        total_ttft_ms += ttft_ms

        if use_routewise:
            locality_store.observe(
                domain=CacheDomain(
                    principal_id="bench",
                    session_digest="sess-1",
                    provider=chosen,
                    account="acct-1",
                    model_id="deepseek-v3",
                ),
                logical_request_id=f"req-{t}",
                attempt_id=f"att-{t}",
                observation_state="HIT" if cached_reads > 0 else "MISS",
                input_tokens=context_tokens,
                cache_read_tokens=cached_reads,
            )

    return {
        "configuration": mode,
        "turns": turns,
        "final_context_tokens": context_tokens,
        "total_input_tokens": total_input,
        "total_cached_tokens": total_cached,
        "total_uncached_tokens": total_uncached,
        "token_reuse_rate": round(total_cached / max(1, total_input), 4),
        "compression_tokens_saved": compression_tokens_saved,
        "migrations": migrations,
        "avg_ttft_ms": round(total_ttft_ms / max(1, turns), 2),
        "total_cost_usd": str(total_cost.quantize(Decimal("0.000001"))),
    }


def run_all(turns: int = 30) -> dict[str, Any]:
    configs = (
        "baseline",
        "existing_locus",
        "pgm_inspired",
        "routewise_inspired",
        "combined_locus_r29",
    )
    return {
        "evidence_class": "synthetic_comparative_cache_simulation",
        "turns": turns,
        "results": [_simulate(c, turns=turns) for c in configs],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--turns", type=int, default=30)
    args = parser.parse_args(argv)
    print(json.dumps(run_all(turns=args.turns), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
