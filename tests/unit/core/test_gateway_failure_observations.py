from types import SimpleNamespace

import pytest

from gateway.admission_controller import AdmissionController
from gateway.admission_capacity_planner import CapacityPlanner
from gateway.config import GatewayConfig
from gateway.runtime.http_observability import HTTPAttemptObserver
from gateway.runtime.coordinator_attempt_execution import make_target_dispatch_key


class _Handler:
    def __init__(self, controller):
        self.controller = controller

    def _ctl(self):
        return self.controller

    def _client_is_disconnected(self):
        return False


@pytest.mark.parametrize("status,incomplete", [(429, False), (503, False), (0, False), (200, True)])
def test_http_failure_observation_keeps_pinned_dispatch_provenance(status, incomplete):
    now = [100.0]
    config = GatewayConfig(adaptive_capacity_mode="shadow")
    controller = AdmissionController(config, clock=lambda: now[0])
    controller._capacity_planner = CapacityPlanner(config, clock=lambda: now[0])
    target = make_target_dispatch_key(
        provider="provider-a", account="account-a", environment="staging",
        model="qwen3:8b", endpoint="/v1/chat:completions",
    )
    log = SimpleNamespace(
        dispatch_target_key=target, dispatch_start_monotonic=99.0,
        dispatch_end_monotonic=100.0, dispatch_concurrency=2,
        admission_concurrency=2, queue_wait_ms=15.0,
        served_provider="provider-a", provider_id="provider-a",
        account="account-a", environment="staging",
        endpoint="/v1/chat:completions", endpoint_id="", path="",
        request_kind="interactive", request_priority=1,
        stream_requested=False,
    )
    observer = HTTPAttemptObserver(
        handler=_Handler(controller), environment="staging", views=None,
        state={}, request_id="req-1", route_model="qwen3:8b",
        log_entry=log, client="client-1", observe=lambda *args, **kwargs: None,
    )
    error = SimpleNamespace(message="upstream error", kind=None)
    result = SimpleNamespace(
        status=status, headers={}, body=b"", error=None if incomplete else error,
        terminal_incomplete=incomplete, guard_verdict=None,
        dispatch_start_monotonic=99.0, dispatch_end_monotonic=100.0,
        dispatch_concurrency=2,
    )
    observer.controller_reports(result)

    observations = controller._capacity_planner._observations[target]
    assert len(observations) == 1
    observation = observations[0]
    assert observation.target_key == target
    assert observation.provider == "provider-a"
    assert observation.account == "account-a"
    assert observation.model == "qwen3:8b"
    assert observation.endpoint == "/v1/chat:completions"
    assert observation.dispatch_start_time == 99.0
    assert observation.dispatch_end_time == 100.0
    assert observation.concurrency_at_dispatch == 2
    assert observation.interval_provenance == "measured"
    assert observation.output_tokens is None
    assert observation.outcome in {"429", "5xx", "transport_error"}
