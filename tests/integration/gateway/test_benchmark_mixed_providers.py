"""Contract tests for the synthetic twelve-client mixed-provider profile."""

from __future__ import annotations

import importlib.util
import random
from pathlib import Path


_PATH = Path(__file__).resolve().parents[3] / "benchmarks" / "benchmark_mixed_providers.py"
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


def test_benchmark_binds_serving_application_to_pinned_runtime():
    class Server:
        pass

    runtime = object()
    server = Server()

    application = BENCHMARK.bind_serving_application(server, runtime)

    assert application is server.application
    assert application.runtime is runtime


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


def _passing_qualification_result():
    return {
        "configuration": {
            "global_limit": 48,
            "provider_caps": {provider: 12 for provider in BENCHMARK.PROVIDERS},
            "queue_size": 96,
            "model_ceiling": 12,
        },
        "single_client_summary": {
            "clients": {client: {"errors": 0, "rejected": 0}
                        for client in BENCHMARK.CLIENTS},
        },
        "observed": {
            "global_active_peak": 32,
            "active_by_provider_peak": {
                provider: 8 for provider in BENCHMARK.PROVIDERS},
            "queue_depth_peak": 16,
            "model_capacity_peak": {
                "provider:model": {"active_peak": 8},
            },
        },
        "cancellation_cleanup": {
            "shutdown_drained": True,
            "shared_active_after_cleanup": 0,
            "queue_after_cleanup": 0,
            "worker_threads_remaining": 0,
        },
    }


def test_qualification_fails_on_request_errors_even_with_fair_clients():
    result = _passing_qualification_result()
    result["single_client_summary"]["clients"][BENCHMARK.CLIENTS[0]]["errors"] = 1

    qualification = BENCHMARK.validate_qualification_result(result)

    assert qualification["status"] == "FAIL"
    assert any("request error" in failure
               for failure in qualification["failures"])


def test_qualification_passes_only_within_capacity_and_clean_shutdown():
    result = _passing_qualification_result()
    assert BENCHMARK.validate_qualification_result(result) == {
        "status": "PASS", "failures": [],
    }

    result["observed"]["global_active_peak"] = 49
    result["cancellation_cleanup"]["queue_after_cleanup"] = 1
    qualification = BENCHMARK.validate_qualification_result(result)
    assert qualification["status"] == "FAIL"
    assert any("global active capacity" in failure
               for failure in qualification["failures"])
    assert any("queued reservations" in failure
               for failure in qualification["failures"])
