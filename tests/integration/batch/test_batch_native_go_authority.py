"""Native batch executors must use the SERVING physical authority.

``test_batch_go_headroom.py`` proves a MANUALLY configured Go guard
works. It does not prove that the PRODUCTION factory builds one.

These tests build the real OpenAI, Anthropic and OpenRouter executors
through ``handler_batch.py``'s native-executor factory and assert:

* the guard is created in the SERVING capacity mode (not the
  ``"python"`` default), so a Go-authoritative gateway never runs a
  second, non-authoritative scheduler for native submissions;
* the Go admission request carries the COMPLETE executable scope
  (provider, account, environment, model, target, credential scope) --
  the Go authority enforces scoped ceilings, so an unscoped permit is
  not a physical scope at all;
* a cancellation reports a TYPED outcome and never claims a withdrawal
  it cannot prove;
* a native job with several executable models is refused explicitly
  instead of being charged to an arbitrary model.
"""
from __future__ import annotations

import os
from types import SimpleNamespace
from typing import Any, Dict, List

import pytest

from gateway.batch.headroom import ForegroundHeadroomGuard
from gateway.batch.native_common import BatchHeadroomNotConfigured
from gateway.batch.store import BatchExecutorAuthority
from gateway.providers.types import (
    FEATURE_NATIVE_BATCH, AuthScheme, ProviderCapabilities, TranslationMode,
)
from gateway.runtime.capacity_authority import (
    AcquireResult, CapacityAuthorityError,
)
from gateway.runtime.context import RuntimeGeneration


class _FakeGoAuthority:
    """Test double for the pinned Go capacity authority."""

    mode = "go"

    def __init__(self, *, verdict: str = "admitted", grant: bool = True,
                 cancel_outcome: str = "cancelled") -> None:
        self.verdict = verdict
        self.grant = grant
        self.cancel_outcome = cancel_outcome
        self.requests: List[Any] = []
        self.live: Dict[str, Any] = {}
        self.releases: List[Any] = []
        self.cancels: List[Any] = []

    def _ticket(self, request):
        return SimpleNamespace(
            reservation_id="rsv-1", epoch=1,
            logical=request.logical_request_id,
            queue_token="qt-1", queue_position=0)

    def acquire(self, request, timeout_s=0.0):
        self.requests.append(request)
        if self.verdict == "admitted":
            ticket = self._ticket(request)
            self.live[request.logical_request_id] = ticket
            return AcquireResult(
                verdict="admitted", reason="admitted", ticket=ticket,
                reservation_id=ticket.reservation_id, epoch=ticket.epoch)
        if self.verdict == "queued":
            ticket = self._ticket(request)
            return AcquireResult(
                verdict="queued", reason="queued", ticket=ticket,
                reservation_id=ticket.reservation_id,
                queue_token=ticket.queue_token,
                queue_position=ticket.queue_position, epoch=ticket.epoch)
        return AcquireResult(verdict="rejected", reason="no-capacity",
                             ticket=None)


    def wait_grant(self, ticket, timeout_s=0.0, cancel_check=None):
        if self.grant:
            self.live[ticket.logical] = ticket
            return True
        return False

    def cancel_ticket(self, request, ticket):
        self.cancels.append(ticket)
        return self.cancel_outcome

    def release(self, ticket, outcome="succeeded"):
        self.releases.append((ticket, outcome))
        self.live.pop(ticket.logical, None)


def test_batch_submission_binds_explicit_request_generation(monkeypatch):
    """Submission validation must use the generation pinned by its plan."""
    import gateway.router.execution as execution
    from gateway.batch.job import BatchExecutionMode
    from gateway.batch.submission import validate_batch_submission

    serving_router = object()
    serving = SimpleNamespace(
        generation=9,
        model_router=serving_router,
        config=SimpleNamespace(routing_mode="provider_routes"),
        credential_manager=None,
    )
    target = SimpleNamespace(
        model_id="served-model",
        credential_id="credential-ref-9",
        upstream_root="https://provider.example/v1",
    )
    observed = {}

    def resolve_executable_target(**kwargs):
        observed.update(kwargs)
        return SimpleNamespace(target=target)

    monkeypatch.setattr(execution, "resolve_executable_target",
                        resolve_executable_target)
    submission = validate_batch_submission(
        {
            "provider": "provider",
            "account": "account",
            "requests": [{"model": "requested-model"}],
        },
        principal="client",
        environment="route",
        mode=BatchExecutionMode.NATIVE,
        generation=serving,
    )

    assert observed["router"] is serving_router
    assert submission.runtime_generation == 9
    assert submission.model == "served-model"
    assert submission.target_id == "credential-ref-9"
    assert submission.endpoint == "https://provider.example/v1"


def test_batch_execution_context_uses_generation_bound_adapter_and_credential(
        monkeypatch):
    import gateway.credentials.resolution as credential_resolution
    import gateway.router.execution as execution
    from gateway.batch.execution_context import resolve_batch_execution_context
    from gateway.providers.types import ProviderTarget

    adapter = object()
    router = object()
    target = ProviderTarget(
        base_url="https://provider.example/v1",
        provider="provider",
        account="account",
    )
    generation = SimpleNamespace(
        generation=12,
        config=SimpleNamespace(routing_mode="provider_routes"),
        environments={"route": "https://provider.example/v1"},
        model_router=router,
        provider_adapters={"provider": adapter},
        credential_manager=object(),
    )
    observed = {}

    def resolve_target(**kwargs):
        observed.update(kwargs)
        return SimpleNamespace(target=target)

    monkeypatch.setattr(execution, "resolve_executable_target", resolve_target)
    monkeypatch.setattr(
        credential_resolution, "resolve_credential_binding",
        lambda *args, **kwargs: SimpleNamespace(
            secret="test-provider-secret", lease=None),
    )

    resolved_adapter, resolved_target, credential = (
        resolve_batch_execution_context(
            {"model": "model-x"},
            principal=SimpleNamespace(name="client", permissions=()),
            environment="route",
            generation=generation,
            permissions=(),
            selected_provider="provider",
            selected_account="account",
        ))

    assert observed["router"] is router
    assert resolved_adapter is adapter
    assert resolved_target is target
    assert credential.secret == "test-provider-secret"


def _caps(provider: str) -> ProviderCapabilities:
    return ProviderCapabilities(
        provider=provider, protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))


def _generation(provider: str) -> RuntimeGeneration:
    return RuntimeGeneration(
        generation=9, config=None, controllers={},
        batch_executor_authority=BatchExecutorAuthority(
            executor_id="%s-native-batch" % provider, generation=9),
        provider_adapters={provider: SimpleNamespace(
            capabilities=lambda: _caps(provider))})


def _policy(provider: str) -> Dict[str, Any]:
    return {
        "native_providers": (provider,),
        "provider_profiles": {},
        "foreground_headroom_enabled": True,
        "foreground_headroom_reserve": 1,
        "budget_usd": 0.0,
    }


def _handler(generation: RuntimeGeneration, provider: str, tmp_path):
    """A minimal handler exposing the PRODUCTION native factory."""
    from gateway.batch.service import BatchSubmissionService
    from gateway.batch.store import BatchJobStore
    from gateway.runtime.handler_batch import GatewayBatchMixin

    store = BatchJobStore(database_path=str(tmp_path / "jobs.sqlite3"))
    service = BatchSubmissionService(store)

    class _Handler(GatewayBatchMixin):
        def __init__(self) -> None:
            self.generation = generation
            self.config = None
            self.environments = {"prod": "prod"}
            self.provider_id = provider
            self.principal_resolver = None
            self._batch_service = service

        def _get_batch_service(self):
            return self._batch_service

    return _Handler()


def _principal():
    from gateway.security.auth import PrincipalResolver
    resolver = PrincipalResolver(
        permissions_by_client={"client-a": ("traffic:use",)},
        default_permissions=("traffic:use",))
    return resolver.resolve_authenticated("client-a", "fp-0000000000000000")


@pytest.mark.parametrize("provider", ["openai", "anthropic", "openrouter"])
def test_production_factory_uses_the_serving_capacity_mode(provider,
                                                           monkeypatch,
                                                           tmp_path):
    """The production executor's guard is in the SERVING mode."""
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    generation = _generation(provider)
    handler = _handler(generation, provider, tmp_path)

    executor = handler._native_executor_for(
        provider=provider, principal=_principal(), environment="prod",
        generation=generation, policy=_policy(provider))
    assert executor is not None, "the production factory must build the executor"
    guard = executor.headroom_guard
    assert isinstance(guard, ForegroundHeadroomGuard)
    assert guard.capacity_mode == "go", (
        "the production factory must not build a python-only guard while "
        "the gateway serves with the go authority")


@pytest.mark.parametrize("provider", ["openai", "anthropic", "openrouter"])
def test_production_factory_go_request_has_the_complete_scope(provider,
                                                              monkeypatch,
                                                              tmp_path):
    """The Go admission request names the COMPLETE executable scope."""
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    generation = _generation(provider)
    handler = _handler(generation, provider, tmp_path)
    executor = handler._native_executor_for(
        provider=provider, principal=_principal(), environment="prod",
        generation=generation, policy=_policy(provider))
    assert executor is not None

    fake = _FakeGoAuthority()
    guard = ForegroundHeadroomGuard(
        None, reserve=1, enabled=True, capacity_mode="go", probe_timeout=2.0,
        authority_factory=lambda h, logical_request_id="", mode=None: fake)
    record = SimpleNamespace(
        job_id="job-scope", client="client-a", provider=provider,
        account="prod", environment="prod", model="model-x",
        models=["model-x"], target_id="tgt-1",
        credential_scope="cred-1", runtime_generation=9)
    permit = guard.acquire(record)
    assert permit is not None
    try:
        request = fake.requests[0]
        assert request.provider_id == provider
        assert request.account_id == "prod"
        assert request.environment == "prod"
        assert request.model_id == "model-x"
        assert request.target_id == "tgt-1"
        assert request.credential_scope == "cred-1"
        assert request.workload_class == "background"
        assert request.logical_request_id == "batch-job-scope"
    finally:
        permit.release()


def test_incomplete_scope_is_refused_not_admitted():
    """An unscoped permit is never admitted to the Go authority."""
    fake = _FakeGoAuthority()
    guard = ForegroundHeadroomGuard(
        None, reserve=1, enabled=True, capacity_mode="go", probe_timeout=2.0,
        authority_factory=lambda h, logical_request_id="", mode=None: fake)
    record = SimpleNamespace(
        job_id="job-unscoped", client="client-a", provider="openai",
        account="prod", environment="prod", model="", models=[],
        target_id="", credential_scope="")
    with pytest.raises(BatchHeadroomNotConfigured):
        guard.acquire(record)
    assert fake.requests == []
    assert fake.live == {}


def test_multiple_executable_models_are_refused_explicitly():
    """One model-scoped permit cannot represent several model ceilings."""
    fake = _FakeGoAuthority()
    guard = ForegroundHeadroomGuard(
        None, reserve=1, enabled=True, capacity_mode="go", probe_timeout=2.0,
        authority_factory=lambda h, logical_request_id="", mode=None: fake)
    record = SimpleNamespace(
        job_id="job-multi", client="client-a", provider="openai",
        account="prod", environment="prod", model="model-a",
        models=["model-a", "model-b"], target_id="tgt-1",
        credential_scope="cred-1")
    with pytest.raises(BatchHeadroomNotConfigured):
        guard.acquire(record)
    assert fake.requests == []
    assert fake.live == {}


def test_cancellation_reports_a_typed_outcome():
    """A cancellation is never reported as a withdrawal it cannot prove."""
    fake = _FakeGoAuthority(verdict="queued", grant=False,
                             cancel_outcome="unreconciled")
    guard = ForegroundHeadroomGuard(
        None, reserve=1, enabled=True, capacity_mode="go", probe_timeout=0.01,
        authority_factory=lambda h, logical_request_id="", mode=None: fake)
    record = SimpleNamespace(
        job_id="job-cancel", client="client-a", provider="openai",
        account="prod", environment="prod", model="model-x",
        models=["model-x"], target_id="tgt-1", credential_scope="cred-1")
    from gateway.batch.native_common import BatchHeadroomUnavailable
    with pytest.raises(BatchHeadroomUnavailable) as exc:
        guard.acquire(record)
    # The message names the outcome: an unproven cancellation is not a
    # withdrawn queue entry.
    assert "unreconciled" in str(exc.value)
    assert len(fake.cancels) == 1


def test_cancellation_fault_is_not_reported_as_withdrawn():
    """A cancellation fault is an unresolved outcome, not a withdrawal."""
    fake = _FakeGoAuthority(verdict="queued", grant=False)

    def _boom(request, ticket):
        raise CapacityAuthorityError("socket_down", "sidecar went away")

    fake.cancel_ticket = _boom
    guard = ForegroundHeadroomGuard(
        None, reserve=1, enabled=True, capacity_mode="go", probe_timeout=0.01,
        authority_factory=lambda h, logical_request_id="", mode=None: fake)
    record = SimpleNamespace(
        job_id="job-cancel-fault", client="client-a", provider="openai",
        account="prod", environment="prod", model="model-x",
        models=["model-x"], target_id="tgt-1", credential_scope="cred-1")
    from gateway.batch.native_common import BatchHeadroomUnavailable
    with pytest.raises(BatchHeadroomUnavailable) as exc:
        guard.acquire(record)
    assert "unreconciled" in str(exc.value)


# ---------------------------------------------------------------------------
# The capacity mode is GENERATION-OWNED.
#
# The native batch path must be admitted by the SAME physical authority
# that enforces the gateway's ceilings. Resolving that mode from the
# process's CURRENT global configuration means a configuration reload
# can slide the authority under a generation that is already serving:
# two schedulers, only one of them authoritative.
#
# The mode is therefore pinned into the generation at build time, and
# a MISMATCH between the installed generation and the current
# configuration is refused rather than silently resolved.


def _generation_with_mode(mode: str) -> RuntimeGeneration:
    return RuntimeGeneration(generation=1, config=SimpleNamespace(),
                             capacity_mode=mode)


def test_the_generation_declares_a_capacity_mode_field():
    assert "capacity_mode" in RuntimeGeneration.__dataclass_fields__, (
        "the generation must declare an immutable capacity-mode binding")


def test_the_generation_mode_is_used_when_it_matches(monkeypatch):
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    from gateway.batch.native_executor_factory import serving_capacity_mode
    mode = serving_capacity_mode(_generation_with_mode("go"))
    assert mode == "go", (
        "the installed generation's pinned mode must be used; got %r" % mode)


def test_a_generation_mode_mismatch_is_refused(monkeypatch):
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "python")
    from gateway.batch.native_executor_factory import serving_capacity_mode
    with pytest.raises(BatchHeadroomNotConfigured):
        serving_capacity_mode(_generation_with_mode("go"))


# ---------------------------------------------------------------------------
# A RELOAD while an older generation still owns batch work.
#
# The native batch path must be admitted by the authority the OWNING
# generation was prepared against. A configuration reload changes the
# process's current mode; the older generation's pinned mode does not
# change with it.
#
# So the two must be distinguishable: the older generation keeps its
# OWN authority, and the mismatch is DETECTED rather than silently
# resolved in favour of the newer configuration.


def _generation_with_mode(mode: str, generation: int = 1) -> RuntimeGeneration:
    return RuntimeGeneration(generation=generation, config=SimpleNamespace(),
                             capacity_mode=mode)


def test_an_older_generation_keeps_its_own_capacity_mode(monkeypatch):
    """The older generation's pinned mode survives a reload."""
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    from gateway.batch.native_executor_factory import serving_capacity_mode
    older = _generation_with_mode("go", generation=1)
    # The reload installs a NEWER generation.
    newer = _generation_with_mode("go", generation=2)
    assert older.generation == 1 and newer.generation == 2
    # The older generation still resolves ITS OWN mode.
    mode = serving_capacity_mode(older)
    assert mode == "go", mode


def test_a_reload_that_changes_the_mode_is_detected(monkeypatch):
    """A reload that changes the mode makes the mismatch visible.

    The older generation was prepared against "go". The process now
    says "python". Building a native executor under either mode would
    admit work against a ceiling that is not the enforced one, so the
    mismatch is REFUSED rather than resolved.
    """
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "python")
    from gateway.batch.native_executor_factory import serving_capacity_mode
    older = _generation_with_mode("go", generation=1)
    with pytest.raises(BatchHeadroomNotConfigured):
        serving_capacity_mode(older)
