#!/usr/bin/env python3
"""Synthetic micro-benchmark for cache-affinity bookkeeping overhead.

Measures the incremental latency of (a) OpenRouter session derivation,
(b) affinity-store remember/recall, and (c) router candidate reordering vs.
the no-affinity baseline. All fixtures are local and synthetic; this makes
no live-provider latency or cache-hit claim.

Run: python3 benchmarks/benchmark_cache_affinity.py
"""
from __future__ import annotations

import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gateway.models import ModelCapabilities, ModelRegistry, ModelSpec
from gateway.router import RoutingPolicy, Router
from gateway.router.affinity import (
    CacheAffinityStore,
    CacheAffinityTarget,
    affinity_key,
    derive_openrouter_session_id,
)

N = 10_000


def _registry() -> ModelRegistry:
    def caps():
        return ModelCapabilities(
            features=frozenset({"tools", "streaming"}), context_window=32_000)
    return ModelRegistry([
        ModelSpec(model_id="fast-a", provider="alpha", account="prod",
                  upstream_model_id="alpha/fast-1", capabilities=caps(),
                  environment="prod", upstream_root="https://a.example",
                  forwarded_path="/v1/chat/completions", aliases=("code-fast",)),
        ModelSpec(model_id="fast-b", provider="beta", account="lab",
                  upstream_model_id="beta/fast-1", capabilities=caps(),
                  environment="lab", upstream_root="https://b.example",
                  forwarded_path="/v1/chat/completions", aliases=("code-fast",)),
    ])


def _timeit(fn, n: int = N) -> float:
    start = time.perf_counter()
    for _ in range(n):
        fn()
    return (time.perf_counter() - start) / n * 1_000_000  # microseconds/op


def main() -> None:
    router = Router(_registry(), RoutingPolicy(
        preferred_targets=("fast-a", "fast-b"), health={}))
    store = CacheAffinityStore(max_entries=2048, ttl_seconds=600)
    key = affinity_key(principal_name="bench-client", provider="",
                       account="", model_key="fast-a",
                       client_session_id="bench-session-1")
    assert key is not None
    store.remember(key, CacheAffinityTarget(
        provider="alpha", account="prod", model_id="alpha/fast-1",
        registry_model="fast-a"))

    baseline_us = _timeit(lambda: router.resolve("code-fast"))
    affinity_us = _timeit(lambda: router.resolve(
        "code-fast", affinity_hint=("beta", "lab", "fast-b")))
    derive_us = _timeit(lambda: derive_openrouter_session_id(
        principal_name="bench-client", provider="openrouter",
        account="prod", model="m", client_session_id="bench-session-1"))
    recall_us = _timeit(lambda: store.recall(key))
    remember_us = _timeit(lambda: store.remember(key, CacheAffinityTarget(
        provider="alpha", account="prod", model_id="alpha/fast-1",
        registry_model="fast-a")))

    print(f"router baseline (no hint):   {baseline_us:.2f} us/op")
    print(f"router with affinity hint:   {affinity_us:.2f} us/op")
    print(f"session derivation (HMAC):   {derive_us:.2f} us/op")
    print(f"affinity recall:             {recall_us:.2f} us/op")
    print(f"affinity remember:           {remember_us:.2f} us/op")
    print(f"total added per request:     "
          f"{(affinity_us - baseline_us) + derive_us + recall_us + remember_us:.2f} us/op (synthetic)")
    # Sanity bound: bookkeeping must stay well under 1ms/op.
    total = (affinity_us - baseline_us) + derive_us + recall_us + remember_us
    assert total < 1000, f"affinity overhead unexpectedly high: {total:.1f} us"


if __name__ == "__main__":
    main()
