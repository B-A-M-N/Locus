"""Coordinator execute_logical_request: lifecycle-authorized attempt loop.

Uses an injected fake ``execute`` (no sockets): proves the coordinator --
not the adapter -- owns retry/terminal decisions, stable attempt IDs,
UNKNOWN-never-replays, truncated-200-is-failure, cancellation, attempt
budget, and budget settlement on every exit path.
"""

from types import SimpleNamespace

import pytest

from gateway.providers.base import (
    AdapterCapabilitiesError,
    ProviderError,
    ProviderErrorKind,
)
from gateway.providers.execution import AttemptResult
from gateway.runtime.context import RequestPlan, RequestResources
from gateway.runtime.coordinator import RequestCoordinator
from gateway.transport import OutcomeEvidence


def _plan():
    generation = SimpleNamespace(accounting_service=None, config=None)
    route = SimpleNamespace(environment="test-env")
    return RequestPlan(
        logical_request_id="lreq-test-1",
        generation=generation,
        route=route,
        principal=SimpleNamespace(name="client-a", permissions=()),
    )


def _coord():
    return RequestCoordinator(handler=SimpleNamespace())


def _run(plan, execute, **kwargs):
    resources = RequestResources()
    coord = _coord()
    kwargs.setdefault("adapter", SimpleNamespace(name="fake-adapter"))
    kwargs.setdefault("target", SimpleNamespace(provider="p1"))
    kwargs.setdefault("request", SimpleNamespace(kind="fake"))
    kwargs.setdefault("credential", SimpleNamespace(secret="s3cr3t"))
    with resources:
        return coord.execute_logical_request(plan, resources, execute=execute,
                                             **kwargs)


def _ok(status=200):
    return AttemptResult(adapter_name="fake-adapter",
                         target=SimpleNamespace(provider="p1"),
                         request=SimpleNamespace(kind="fake"),
                         status=status)


def _err(status, kind, evidence=OutcomeEvidence.EXECUTED):
    return AttemptResult(adapter_name="fake-adapter",
                         target=SimpleNamespace(provider="p1"),
                         request=SimpleNamespace(kind="fake"),
                         status=status,
                         error=ProviderError(kind=kind,
                                             message="%s boom" % (kind,)),
                         evidence=evidence)


def test_success_first_try_completes_with_stable_id():
    outcome = _run(_plan(), lambda **kw: _ok())
    assert outcome.status == "completed"
    assert outcome.attempts == 1
    assert outcome.attempt_ids == ("lreq-test-1#a1",)
    assert outcome.result.status == 200


def test_retryable_then_success_replays_once_and_waits():
    calls = []
    waits = []

    def execute(**kw):
        calls.append(1)
        if len(calls) == 1:
            return _err(429, ProviderErrorKind.RATE_LIMITED)
        return _ok()

    outcome = _run(_plan(), execute,
                   retry_wait=lambda n, d: waits.append(n) or 0)
    assert outcome.status == "completed"
    assert outcome.attempts == 2
    assert outcome.attempt_ids == ("lreq-test-1#a1", "lreq-test-1#a2")
    assert waits == [1]


def test_auth_failure_fails_without_retry():
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(401, ProviderErrorKind.AUTH_FAILURE)

    outcome = _run(_plan(), execute)
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert len(calls) == 1


def test_unknown_evidence_terminates_uncertain_without_replay():
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(0, ProviderErrorKind.UPSTREAM_OUTAGE,
                    evidence=OutcomeEvidence.UNKNOWN)

    outcome = _run(_plan(), execute)
    assert outcome.status == "uncertain"
    assert outcome.attempts == 1
    assert len(calls) == 1


def test_truncated_200_is_failure_never_success():
    outcome = _run(_plan(), lambda **kw: AttemptResult(
        adapter_name="fake-adapter",
        target=SimpleNamespace(provider="p1"),
        request=SimpleNamespace(kind="fake"),
        status=200, terminal_incomplete=True,
        evidence=OutcomeEvidence.EXECUTED))
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert "truncated" in outcome.reason


def test_capability_refusal_is_local_failure_no_dispatch():
    def execute(**kw):
        raise AdapterCapabilitiesError("no video here", feature="video")

    outcome = _run(_plan(), execute)
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert outcome.result.evidence is OutcomeEvidence.NOT_SENT


def test_unexpected_exception_is_uncertain_not_notsent():
    def execute(**kw):
        raise RuntimeError("socket blew up mid-write?")

    outcome = _run(_plan(), execute)
    assert outcome.status == "uncertain"
    assert outcome.attempts == 1


def test_attempt_budget_bounds_retries():
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(503, ProviderErrorKind.UPSTREAM_OUTAGE)

    outcome = _run(_plan(), execute, max_attempts=2)
    assert outcome.status == "failed"
    assert outcome.attempts == 2
    assert len(calls) == 2


def test_non_idempotent_never_replays():
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(503, ProviderErrorKind.UPSTREAM_OUTAGE)

    outcome = _run(_plan(), execute, idempotent=False, max_attempts=3)
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert len(calls) == 1


def test_cancel_before_next_attempt_stops_loop():
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(503, ProviderErrorKind.UPSTREAM_OUTAGE)

    cancelled = {"stop": False}

    def cancel_check():
        return cancelled["stop"]

    def execute2(**kw):
        calls.append(1)
        cancelled["stop"] = True
        return _err(503, ProviderErrorKind.UPSTREAM_OUTAGE)

    outcome = _run(_plan(), execute2, cancel_check=cancel_check)
    assert outcome.status == "cancelled"
    assert outcome.attempts == 1
    assert len(calls) == 1


def test_budget_reservation_settles_on_every_exit():
    settled = []

    class FakeReservation:
        def __init__(self):
            self.settled_with = None

    class FakeService:
        def note_dispatch(self, *a, **k):
            pass

        def record_attempt(self, *a, **k):
            return object()

        def settle(self, reservation, outcome):
            settled.append(outcome)

    generation = SimpleNamespace(accounting_service=FakeService(),
                                 config=None)
    plan = RequestPlan(logical_request_id="lreq-budget",
                       generation=generation,
                       route=SimpleNamespace(environment="test-env"),
                       principal=SimpleNamespace(name="c", permissions=()))
    reservation = FakeReservation()
    # settle() on the fake service ignores the reservation object itself.
    outcome = _run(plan, lambda **kw: _ok(), reservation=reservation)
    assert outcome.status == "completed"
    assert settled == ["completed"]

    settled.clear()
    outcome = _run(plan,
                   lambda **kw: _err(0, ProviderErrorKind.UPSTREAM_OUTAGE,
                                     evidence=OutcomeEvidence.UNKNOWN),
                   reservation=FakeReservation())
    assert outcome.status == "uncertain"
    assert settled == ["uncertain"]


def test_wasted_retry_attempts_are_marked():
    seen = []

    class FakeService:
        def note_dispatch(self, *a, **k):
            pass

        def record_attempt(self, observation, **k):
            seen.append(observation)
            return object()

        def settle(self, reservation, outcome):
            pass

    generation = SimpleNamespace(accounting_service=FakeService(),
                                 config=None)
    plan = RequestPlan(logical_request_id="lreq-wasted",
                       generation=generation,
                       route=SimpleNamespace(environment="test-env"),
                       principal=SimpleNamespace(name="c", permissions=()))
    calls = []

    def execute(**kw):
        calls.append(1)
        if len(calls) == 1:
            return _err(429, ProviderErrorKind.RATE_LIMITED)
        return _ok()

    outcome = _run(plan, execute)
    assert outcome.status == "completed"
    assert [o.wasted for o in seen] == [True, False]


def test_outcome_is_immutable_value():
    outcome = _run(_plan(), lambda **kw: _ok())
    with pytest.raises(Exception):
        outcome.status = "failed"
