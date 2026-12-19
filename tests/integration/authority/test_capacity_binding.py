"""Slice: immutable capacity binding across retries (P0-02).

A retry physical attempt must be built from the pinned
``CapacityBinding`` — never re-derived from route state. In
particular the retry must not fall back to the inbound route alias
(``route_model``) when the authorized executable model differs, and
must not drop environment, target, endpoint, or generation pins.

These tests use a scripted authority (no sidecar, no live traffic);
the live end-to-end identity proof lives in
``test_go_retry_reconnect_end_to_end.py``.
"""
from __future__ import annotations

import dataclasses
from types import SimpleNamespace

import pytest

from gateway.runtime.capacity_authority import (
    CapacityBinding,
    CapacityRequest,
    resolve_capacity_mode,
)
from gateway.runtime.coordinator_admission import AdmissionHolder


class _FakeGoAuthority:
    """Scripted authority: admits everything, records requests."""

    def __init__(self) -> None:
        self.requests = []

    def acquire(self, request, timeout_s=0.0):
        from gateway.runtime.go_capacity_authority import GoTicket
        self.requests.append(request)
        ticket = GoTicket(
            logical_request_id=request.logical_request_id,
            reservation_id="rsv-bind-1", epoch=7,
            verdict="admitted", queue_token="",
            attempt_id=request.attempt_id,
            idempotency_key=request.idempotency_key,
        )
        return SimpleNamespace(verdict="admitted", reason="admitted",
                               ticket=ticket)


def _initial_request() -> CapacityRequest:
    binding = CapacityBinding(
        provider_id="prov-b", account_id="acct-b",
        environment="prod", model_id="exec-y",
        target_id="tgt-1", endpoint="/v1/x",
        credential_scope="scope-1", client_id="cli-1",
        workload_class="foreground", runtime_generation=3,
    )
    return binding.initial_request(
        logical_request_id="L-bind-1", worker_id="worker-1",
        priority=1, deadline_unix_nano=9_999_999_999,
        idempotency_key="k-bind-1")


def _holder(monkeypatch: pytest.MonkeyPatch):
    fake = _FakeGoAuthority()
    monkeypatch.setattr(
        "gateway.runtime.coordinator_admission.capacity_authority_for",
        lambda *args, **kwargs: fake)
    handler = SimpleNamespace()
    holder = AdmissionHolder(
        handler, client="cli-1", route_model="alias-x",
        priority=1, capacity_mode="go")
    holder.logical_request_id = "L-bind-1"
    return holder, fake


def test_binding_pins_initial_and_builds_identical_retry(
        monkeypatch: pytest.MonkeyPatch):
    holder, fake = _holder(monkeypatch)
    req = _initial_request()
    holder.attach(SimpleNamespace(
        _grant_request=req,
        _logical_ticket=SimpleNamespace(request_id="L-bind-1")))
    assert holder.capacity_binding is not None
    assert holder.capacity_binding.model_id == "exec-y"

    ticket = holder.reacquire(timeout_s=1.0, wait_for_cooldown=False,
                              attempt=2)
    assert ticket is not None
    assert len(fake.requests) == 1
    retry = fake.requests[0]
    # Every capacity-scope field identical; only attempt identity,
    # priority, and deadline context change.
    for field in ("provider_id", "account_id", "environment",
                  "model_id", "target_id", "endpoint",
                  "credential_scope", "client_id", "workload_class",
                  "runtime_generation"):
        assert getattr(retry, field) == getattr(req, field), field
    assert retry.attempt_id == "a2"
    assert retry.attempt_kind == "retry"
    assert retry.attempt == 2
    assert retry.idempotency_key != req.idempotency_key
    assert holder.capacity_binding.matches(retry) is True


def test_binding_never_falls_back_to_route_alias(
        monkeypatch: pytest.MonkeyPatch):
    holder, fake = _holder(monkeypatch)
    req = _initial_request()
    holder.attach(SimpleNamespace(
        _grant_request=req,
        _logical_ticket=SimpleNamespace(request_id="L-bind-1")))
    # The holder's inbound route model is an alias that differs from
    # the authorized executable model in the grant.
    assert holder.route_model == "alias-x"
    assert holder.route_model != req.model_id
    ticket = holder.reacquire(timeout_s=1.0, wait_for_cooldown=False,
                              attempt=2)
    assert ticket is not None
    assert fake.requests[0].model_id == "exec-y"
    assert fake.requests[0].model_id != holder.route_model


def test_binding_missing_refuses_fail_closed(
        monkeypatch: pytest.MonkeyPatch):
    holder, fake = _holder(monkeypatch)
    # Mode pinned (as an acquire would pin it) but the grant carried
    # no request to bind — retry must refuse, not guess.
    holder.logical_request_id = "L-bind-missing"
    resolve_capacity_mode("L-bind-missing", default="go")
    diagnostic: dict = {}
    out = holder.reacquire(timeout_s=1.0, wait_for_cooldown=False,
                           attempt=2, result_diagnostic=diagnostic)
    assert out is None
    assert diagnostic.get("rejection_reason") == \
        "capacity_binding_missing"
    assert fake.requests == []


def test_binding_mismatch_refuses_fail_closed(
        monkeypatch: pytest.MonkeyPatch):
    holder, fake = _holder(monkeypatch)
    holder.logical_request_id = "L-bind-mismatch"
    req = dataclasses.replace(_initial_request(),
                              logical_request_id="L-bind-mismatch")
    holder.attach(SimpleNamespace(
        _grant_request=req,
        _logical_ticket=SimpleNamespace(
            request_id="L-bind-mismatch")))
    # Held scopes diverge from the pinned binding (e.g. a ticket
    # swap): refuse rather than charge the wrong scope.
    holder.provider = "other-prov"
    diagnostic: dict = {}
    out = holder.reacquire(timeout_s=1.0, wait_for_cooldown=False,
                           attempt=2, result_diagnostic=diagnostic)
    assert out is None
    assert diagnostic.get("rejection_reason") == \
        "capacity_binding_mismatch"
    assert fake.requests == []


def test_binding_matches_rejects_drift():
    req = _initial_request()
    binding = CapacityBinding.from_request(req)
    assert binding.matches(req) is True
    assert binding.matches(
        dataclasses.replace(req, model_id="zzz")) is False
    assert binding.matches(
        dataclasses.replace(req, environment="")) is False
    assert binding.matches(
        dataclasses.replace(req, runtime_generation=99)) is False


def _go_held_holder(monkeypatch, hook=None):
    """Holder with a pinned binding and a live fake Go grant."""
    from types import SimpleNamespace as _NS
    fake = _FakeGoAuthority()
    monkeypatch.setattr(
        "gateway.runtime.coordinator_admission.capacity_authority_for",
        lambda *args, **kwargs: fake)
    handler = _NS()
    if hook != "missing":
        handler._on_admission_granted = hook
    holder = AdmissionHolder(
        handler, client="cli-1", route_model="alias-x",
        priority=1, capacity_mode="go")
    holder.logical_request_id = "L-handoff-1"
    req = CapacityBinding(
        provider_id="p", account_id="a", environment="e",
        model_id="m", target_id="t", endpoint="",
        credential_scope="s", client_id="cli-1").initial_request(
            logical_request_id="L-handoff-1", worker_id="w",
            priority=1, deadline_unix_nano=1,
            idempotency_key="k-h1")
    holder.attach(_NS(_grant_request=req,
                      _logical_ticket=_NS(
                          request_id="L-handoff-1")))
    # Simulate the post-reacquire state: live Go grant held.
    out = holder.reacquire(timeout_s=1.0, wait_for_cooldown=False,
                           attempt=2)
    assert out is not None
    return holder, fake


def test_retry_handoff_success_takes_hook_once(monkeypatch):
    calls = []
    holder, fake = _go_held_holder(
        monkeypatch, hook=lambda **kw: calls.append(kw))
    assert holder.acquire_execution_for_retry(
        cancel_check=lambda: False, deadline_s=99.0) is None
    assert len(calls) == 1
    assert calls[0]["deadline_s"] == 99.0
    assert holder.held


def test_retry_handoff_missing_hook_settles_failed(
        monkeypatch):
    holder, fake = _go_held_holder(monkeypatch, hook="missing")
    releases = []
    real_release = fake.release if hasattr(fake, "release") else None
    # The fake authority only implements acquire; give it a release
    # recorder for this test.
    def _release(ticket, outcome="succeeded"):
        releases.append(outcome)
        from types import SimpleNamespace as _NS
        return _NS(settled=True, duplicate=False)
    fake.release = _release  # type: ignore[attr-defined]
    # Re-point the holder at the recording authority.
    monkeypatch.setattr(
        "gateway.runtime.coordinator_admission.capacity_authority_for",
        lambda *args, **kwargs: fake)
    reason = holder.acquire_execution_for_retry()
    assert reason == "execution_handoff_unavailable"
    assert releases == ["failed"]
    assert not holder.held


def test_retry_handoff_hook_failure_settles_failed(
        monkeypatch):
    def _boom(**kw):
        raise RuntimeError("boom-transition")
    holder, fake = _go_held_holder(monkeypatch, hook=_boom)
    releases = []
    def _release(ticket, outcome="succeeded"):
        releases.append(outcome)
        from types import SimpleNamespace as _NS
        return _NS(settled=True, duplicate=False)
    fake.release = _release  # type: ignore[attr-defined]
    monkeypatch.setattr(
        "gateway.runtime.coordinator_admission.capacity_authority_for",
        lambda *args, **kwargs: fake)
    reason = holder.acquire_execution_for_retry()
    assert reason == "execution_capacity"
    assert releases == ["failed"]
    assert not holder.held


def test_retry_handoff_non_go_is_noop(monkeypatch):
    from types import SimpleNamespace as _NS
    holder = AdmissionHolder(
        _NS(), client="c", route_model="m",
        priority=1, capacity_mode="python")
    assert holder.acquire_execution_for_retry() is None


def test_retry_handoff_disconnect_settles_cancelled(
        monkeypatch):
    from gateway.runtime.server import (
        ExecutionHandoffError, ExecutionSlotOutcome)
    def _gone(**kw):
        raise ExecutionHandoffError(
            ExecutionSlotOutcome.CLIENT_DISCONNECTED)
    holder, fake = _go_held_holder(monkeypatch, hook=_gone)
    releases = []
    def _release(ticket, outcome="succeeded"):
        releases.append(outcome)
        from types import SimpleNamespace as _NS
        return _NS(settled=True, duplicate=False)
    fake.release = _release  # type: ignore[attr-defined]
    monkeypatch.setattr(
        "gateway.runtime.coordinator_admission.capacity_authority_for",
        lambda *args, **kwargs: fake)
    reason = holder.acquire_execution_for_retry(
        cancel_check=lambda: True)
    assert reason == "client_disconnected"
    assert releases == ["cancelled"]
    assert not holder.held
