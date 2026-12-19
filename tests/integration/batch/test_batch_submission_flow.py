from types import SimpleNamespace

from gateway.batch.submission_flow import submit_validated_batch


class _Service:
    def __init__(self):
        self.submitted = None

    def active_job_count(self):
        return 0

    def submit_job(self, **kwargs):
        self.submitted = kwargs
        return SimpleNamespace(job_id="job-1"), True


def _policy(**updates):
    value = {
        "max_active_jobs": 0,
        "max_job_size": 10,
        "max_total_payload_bytes": 1024,
        "staging_retention_seconds": 120,
        "provider_profiles": {},
    }
    value.update(updates)
    return value


def _submission():
    return SimpleNamespace(
        provider="provider-a", requests=[{"model": "model-a"}])


def test_submission_flow_freezes_generation_policy_into_service_call():
    service = _Service()
    principal = object()
    client_key = object()

    result = submit_validated_batch(
        service=service, submission=_submission(), principal=principal,
        client_key=client_key, policy=_policy())

    assert result.accepted
    assert result.record.job_id == "job-1"
    assert result.created is True
    assert service.submitted["principal"] is principal
    assert service.submitted["client_key"] is client_key
    assert service.submitted["policy"].max_staged_payload_bytes == 1024
    assert service.submitted["policy"].staging_ttl_seconds == 120


def test_submission_flow_rejects_early_limit_without_durable_submit():
    service = _Service()
    policy = _policy(max_active_jobs=1)
    service.active_job_count = lambda: 1

    result = submit_validated_batch(
        service=service, submission=_submission(), principal=object(),
        client_key=None, policy=policy)

    assert not result.accepted
    assert (result.status, result.code) == (429, "batch_capacity_exceeded")
    assert result.message == "Too many active batch jobs (1/1)."
    assert service.submitted is None
