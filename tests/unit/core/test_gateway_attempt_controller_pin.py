"""Pinned admission controller ownership across HTTP attempt reporting."""
from types import SimpleNamespace

from gateway.runtime.http_accounting import (
    UsageRecordContext,
    record_request_views,
)
from gateway.runtime.http_observability import HTTPAttemptObserver


def _poisoned_handler():
    return SimpleNamespace(_ctl=lambda: (_ for _ in ()).throw(
        AssertionError("attempt reporting consulted handler controller")))


def test_provider_outcome_reports_to_the_pinned_controller():
    reports = []
    controller = SimpleNamespace(
        report_429=lambda **kwargs: reports.append(kwargs))
    observer = HTTPAttemptObserver(
        handler=_poisoned_handler(), environment="staging", views=None,
        state={}, request_id="request-1", route_model="m",
        log_entry=SimpleNamespace(
            request_kind="primary", stream_requested=False,
            request_priority=0, provider_id="provider", account="account",
            endpoint="/v1/chat/completions", admission_concurrency=1,
            dispatch_concurrency=1, queue_wait_ms=0),
        client="client", observe=lambda fn, *args, **kwargs: fn(
            *args, **kwargs), controller=controller)

    observer.controller_reports(SimpleNamespace(
        status=429, headers={"Retry-After": "3"}, body=b"", error=None,
        dispatch_start_monotonic=1.0, dispatch_end_monotonic=2.0))

    assert len(reports) == 1
    assert reports[0]["model"] == "m"
    assert reports[0]["provider"] == "provider"
    assert reports[0]["environment"] == "staging"


def test_capacity_projection_uses_the_pinned_controller():
    projected = []
    views = SimpleNamespace(
        record_client_request=lambda *args, **kwargs: None,
        set_route_capacity=lambda *args: projected.append(args))
    controller = SimpleNamespace(get_status=lambda: {
        "active_upstream": 2, "max_concurrent_global": 8,
    })
    context = UsageRecordContext(
        handler=_poisoned_handler(), client="client", environment="staging",
        log_entry=SimpleNamespace(physical_attempts=[], actual_output_tokens=0),
        views=views, controller=controller)

    record_request_views(context)

    assert projected == [("staging", 2, 2, 8)]
