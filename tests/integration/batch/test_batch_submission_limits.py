from __future__ import annotations

from types import SimpleNamespace

from gateway.batch.submission_limits import check_submission_limits


class _Store:
    def __init__(self, jobs=()):
        self.jobs = list(jobs)

    def list_jobs(self):
        return list(self.jobs)


class _Service:
    def __init__(self, active=0, jobs=()):
        self.active = active
        self.store = _Store(jobs)

    def active_job_count(self):
        return self.active


def _policy(**overrides):
    value = {
        "max_active_jobs": 10,
        "max_job_size": 10,
        "max_total_payload_bytes": 10000,
        "provider_profiles": {},
    }
    value.update(overrides)
    return value


def _submission(requests=None):
    return SimpleNamespace(
        provider="provider-a",
        requests=list(requests or [{"model": "m"}]),
    )


def test_submission_limits_accept_within_caps():
    assert check_submission_limits(
        _Service(), _policy(), _submission()) is None


def test_submission_limits_preserve_global_before_provider_order():
    failure = check_submission_limits(
        _Service(active=2), _policy(max_active_jobs=2), _submission())
    assert failure is not None
    assert failure.kind == "active_jobs"
    assert failure.observed == 2
    assert failure.maximum == 2


def test_submission_limits_check_provider_active_before_request_and_size():
    profile = SimpleNamespace(max_active_jobs=1, max_requests_per_batch=1)
    job = SimpleNamespace(terminal=False, provider="provider-a")
    failure = check_submission_limits(
        _Service(jobs=[job]),
        _policy(provider_profiles={"provider-a": profile}, max_job_size=1),
        _submission([{"model": "m"}, {"model": "m"}]),
    )
    assert failure is not None
    assert failure.kind == "provider_active_jobs"


def test_submission_limits_report_provider_request_cap_before_global_size():
    profile = SimpleNamespace(max_active_jobs=None, max_requests_per_batch=1)
    failure = check_submission_limits(
        _Service(), _policy(provider_profiles={"provider-a": profile},
                            max_job_size=1),
        _submission([{"model": "m"}, {"model": "m"}]),
    )
    assert failure is not None
    assert failure.kind == "provider_request_count"


def test_submission_limits_enforce_global_job_size():
    failure = check_submission_limits(
        _Service(), _policy(max_job_size=1),
        _submission([{"model": "m"}, {"model": "m"}]),
    )
    assert failure is not None
    assert failure.kind == "job_size"


def test_submission_limits_enforce_provider_payload_before_total_payload():
    profile = SimpleNamespace(max_payload_bytes=1)
    failure = check_submission_limits(
        _Service(), _policy(provider_profiles={"provider-a": profile},
                            max_total_payload_bytes=1),
        _submission([{"model": "a moderately long model"}]),
    )
    assert failure is not None
    assert failure.kind == "provider_payload_bytes"


def test_submission_limits_enforce_total_payload_cap():
    failure = check_submission_limits(
        _Service(), _policy(max_total_payload_bytes=1),
        _submission([{"model": "a moderately long model"}]),
    )
    assert failure is not None
    assert failure.kind == "total_payload_bytes"
