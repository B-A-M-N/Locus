from __future__ import annotations

import pytest

from benchmarks.qualify_staging_model_caps import MODELS, Sample, simulate


def _trace():
    arrivals = {
        MODELS[0]: [0.0, 0.5, 1.0, 3.0],
        MODELS[1]: [0.0, 0.5, 1.0, 3.0],
    }
    services = {model: [Sample(0.0, 2.0, 40)] for model in MODELS}
    return arrivals, services


def test_higher_model_cap_reduces_queue_timeouts_on_same_trace():
    arrivals, services = _trace()
    at_one = simulate(
        arrivals, services, model_cap=1, queue_wait_seconds=1.5,
        provider_limit=4, global_limit=8, seed=23, window_seconds=4.0)
    at_two = simulate(
        arrivals, services, model_cap=2, queue_wait_seconds=1.5,
        provider_limit=4, global_limit=8, seed=23, window_seconds=4.0)

    assert at_one[MODELS[0]]["queue_timeouts"] > at_two[MODELS[0]]["queue_timeouts"]
    assert at_one[MODELS[1]]["queue_timeouts"] > at_two[MODELS[1]]["queue_timeouts"]
    assert at_two[MODELS[0]]["completed"] == len(arrivals[MODELS[0]])
    assert at_two[MODELS[1]]["completed"] == len(arrivals[MODELS[1]])


def test_same_seed_and_trace_produce_identical_results():
    arrivals, services = _trace()
    args = dict(model_cap=1, queue_wait_seconds=1.0,
                provider_limit=2, global_limit=4, seed=23,
                window_seconds=4.0)
    assert simulate(arrivals, services, **args) == simulate(arrivals, services, **args)


@pytest.mark.parametrize("cap", [1, 2, 4, 8])
def test_cap_sweep_is_deterministic_and_accounts_for_every_arrival(cap):
    arrivals, services = _trace()
    result = simulate(
        arrivals, services, model_cap=cap, queue_wait_seconds=1.5,
        provider_limit=18, global_limit=24, seed=1729, window_seconds=4.0)
    repeated = simulate(
        arrivals, services, model_cap=cap, queue_wait_seconds=1.5,
        provider_limit=18, global_limit=24, seed=1729, window_seconds=4.0)
    assert result == repeated
    for model in MODELS:
        assert result[model]["completed"] + result[model]["queue_timeouts"] == len(arrivals[model])
        assert result[model]["completed_per_arrival_window_second"] >= 0
        assert result[model]["queue_timeout_rate"] >= 0


def test_model_caps_must_fit_fixed_provider_and_global_limits():
    arrivals, services = _trace()
    with pytest.raises(ValueError, match="fit within provider limit"):
        simulate(arrivals, services, model_cap=2,
                 queue_wait_seconds=25.0, provider_limit=3,
                 global_limit=24, seed=23, window_seconds=4.0)


@pytest.mark.parametrize("queue_wait,window", [(-1.0, 4.0), (1.0, 0.0), (float("inf"), 4.0)])
def test_simulation_rejects_nonfinite_or_nonpositive_time_inputs(queue_wait, window):
    arrivals, services = _trace()
    with pytest.raises(ValueError, match="finite and positive"):
        simulate(arrivals, services, model_cap=1,
                 queue_wait_seconds=queue_wait, provider_limit=2,
                 global_limit=4, seed=23, window_seconds=window)
