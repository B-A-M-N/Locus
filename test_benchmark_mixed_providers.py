"""Contract tests for the synthetic twelve-client mixed-provider profile."""

from __future__ import annotations

import importlib.util
import random
from pathlib import Path


_PATH = Path(__file__).resolve().parent / "benchmarks" / "benchmark_mixed_providers.py"
_SPEC = importlib.util.spec_from_file_location("locus_mixed_benchmark", _PATH)
BENCHMARK = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(BENCHMARK)


def test_profile_models_twelve_authenticated_clients_and_four_isolated_routes():
    assert len(BENCHMARK.CLIENTS) == 12
    assert len(BENCHMARK.SECRETS) == 12
    assert set(BENCHMARK.PROVIDERS) == {
        "freeinference", "freeinference_staging", "meta", "openrouter",
    }
    assert BENCHMARK.MODEL["meta"] == "muse-spark-1.3"
    jobs = BENCHMARK.make_jobs(120, 1, random.Random(1729))
    assert {provider for _, provider, _ in jobs} == set(BENCHMARK.PROVIDERS)
    assert {client for _, _, client in jobs} == set(BENCHMARK.CLIENTS)
    assert {client: sum(job[2] == client for job in jobs)
            for client in BENCHMARK.CLIENTS} == {client: 10 for client in BENCHMARK.CLIENTS}


def test_client_summary_reports_completion_fairness_and_refusals():
    requests = []
    for client in BENCHMARK.CLIENTS:
        requests.extend([
            {"client": client, "status": 200, "error": None,
             "cancel_requested": False, "completion_seconds": 0.1,
             "admission_wait_seconds": 0.01},
            {"client": client, "status": 503, "error": None,
             "cancel_requested": False, "completion_seconds": 0.2,
             "admission_wait_seconds": 0.02},
        ])
    summary = BENCHMARK.summarize_client_samples(requests)
    assert summary["jain_completion_rate"] == 1.0
    assert set(summary["clients"]) == set(BENCHMARK.CLIENTS)
    assert all(row["attempted"] == 2 and row["completed"] == 1
               and row["rejected"] == 1 and row["errors"] == 1
               for row in summary["clients"].values())


def test_runtime_snapshot_keys_staging_by_shared_provider_identity():
    class Controller:
        def get_status(self):
            return {
                "provider_id": "freeinference_staging",
                "active_upstream": 2,
                "queued": 3,
                "model_capacity": {"fi-staging-qualification": {
                    "active": 2, "concurrency_limit": 8, "ceiling": 12,
                }},
                "shared_budget": {
                    "gateway_wide": {"active": 5},
                    "active_by_provider": {"freeinference_staging": 2},
                },
            }

    snapshot = BENCHMARK.runtime_snapshot({"staging": Controller()})
    assert snapshot["providers"]["freeinference_staging"]["queued"] == 3
    assert "staging" not in snapshot["providers"]


def test_model_capacity_summary_uses_shared_provider_identity():
    sample = {"providers": {"meta_model_api": {
        "model_capacity": {"muse-spark-1.3": {
            "active": 9, "concurrency_limit": 11, "ceiling": 12,
        }},
    }}}
    summary = BENCHMARK.summarize_model_capacity([sample])
    assert summary["meta:muse-spark-1.3"] == {
        "active_peak": 9, "concurrency_limit_peak": 11, "ceiling": 12,
    }
