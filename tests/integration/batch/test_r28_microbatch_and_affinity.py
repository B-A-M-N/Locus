"""LOC-R28 tests: capability-gated microbatching, foreground headroom, and batch cache affinity."""
from __future__ import annotations

import threading
import time
from types import SimpleNamespace
import pytest

from gateway.admission_controller import AdmissionController
from gateway.batch.headroom import ForegroundHeadroomGuard
from gateway.batch.item_executor import BatchItemContext, BatchItemExecutor
from gateway.batch.job import RequestOutcome
from gateway.batch.microbatch_adapter import (
    MicrobatchItem,
    MicrobatchItemResult,
    SyntheticMicrobatchBackend,
)
from gateway.batch.microbatch_policy import (
    MicrobatchCompatibilityKey,
    MicrobatchPolicy,
    backend_supports_verified_microbatch,
)
from gateway.batch.microbatch_scheduler import MicrobatchScheduler
from gateway.config import GatewayConfig
from gateway.router import affinity as affinity_mod
from gateway.router.affinity import CacheAffinityStore, CacheAffinityTarget


def _key(
    *,
    provider: str = "local-vllm",
    account: str = "acct-1",
    model: str = "llama-3",
    credential_lineage: str = "cred-v1",
    principal: str = "app-a",
) -> MicrobatchCompatibilityKey:
    return MicrobatchCompatibilityKey.build(
        provider=provider,
        account=account,
        model=model,
        credential_lineage=credential_lineage,
        principal_isolation_group=principal,
        protocol="chat_completions",
    )


def _item(req_id: str, tokens: int = 100, payload: bytes = b"{}", principal: str = "app-a") -> MicrobatchItem:
    return MicrobatchItem(
        logical_request_id=req_id,
        principal_id=principal,
        payload_bytes=payload,
        estimated_input_tokens=tokens,
        deadline_monotonic=time.monotonic() + 5.0,
    )


def test_r28_microbatch_capability_gate_rejects_unverified_backends():
    class _OrdinaryChatBackend:
        def execute_single(self, item: MicrobatchItem) -> MicrobatchItemResult:
            return MicrobatchItemResult(logical_request_id=item.logical_request_id, status=200, body=b"{}")

    class _CannotDistinguishBackend:
        supports_microbatch_aggregation = True
        distinguishes_individual_requests = False

        def execute_aggregate(self, items):
            return {}

    assert backend_supports_verified_microbatch(_OrdinaryChatBackend()) is False
    assert backend_supports_verified_microbatch(_CannotDistinguishBackend()) is False
    assert backend_supports_verified_microbatch(SyntheticMicrobatchBackend()) is True

    # Even with enabled=True, an ordinary backend is NEVER aggregated.
    sched = MicrobatchScheduler(policy=MicrobatchPolicy(enabled=True, max_items=4), backend=_OrdinaryChatBackend())
    assert sched.active is False
    res = sched.submit(_key(), _item("r1")).result(timeout=2.0)
    assert res.status == 200


def test_r28_microbatch_bounds_isolation_cancellation_and_exactly_once_settlement():
    backend = SyntheticMicrobatchBackend(cache_status="HIT")
    acquired: list[str] = []
    released: list[str] = []
    settled: list[str] = []

    sched = MicrobatchScheduler(
        policy=MicrobatchPolicy(
            enabled=True,
            max_items=3,
            max_wait_ms=100,
            max_total_input_tokens=500,
            max_total_payload_bytes=4096,
        ),
        backend=backend,
        acquire_permit=lambda it: (acquired.append(it.logical_request_id) or it.logical_request_id),
        release_permit=lambda p: released.append(p),
        on_settle=lambda it, _r: settled.append(it.logical_request_id),
    )

    k1 = _key(credential_lineage="cred-v1", principal="app-a")
    k2 = _key(credential_lineage="cred-v2", principal="app-a")  # Different credential lineage -> MUST NOT aggregate with k1!

    f1 = sched.submit(k1, _item("req-1", tokens=100))
    f2 = sched.submit(k1, _item("req-2", tokens=100))
    # Cancel req-2 while pending -> must NOT cancel req-1 or req-3!
    assert sched.cancel("req-2") is True
    f3 = sched.submit(k1, _item("req-3", tokens=100))
    f4 = sched.submit(k1, _item("req-4", tokens=100))  # 3rd active item in k1 -> triggers flush!
    f_other = sched.submit(k2, _item("req-other", tokens=100))
    sched.flush_key(k2)

    assert f2.result(timeout=2.0).cancelled is True
    assert f1.result(timeout=2.0).status == 200
    assert f3.result(timeout=2.0).status == 200
    assert f4.result(timeout=2.0).status == 200
    assert f_other.result(timeout=2.0).status == 200

    # req-1, req-3, req-4 aggregated together; req-other isolated in its own call.
    assert ["req-1", "req-3", "req-4"] in backend.aggregate_calls
    assert ["req-other"] in backend.aggregate_calls
    # Every acquired permit was released, and every logical request settled exactly once.
    assert sorted(acquired) == ["req-1", "req-3", "req-4", "req-other"]
    assert sorted(released) == ["req-1", "req-3", "req-4", "req-other"]
    assert sorted(settled) == ["req-1", "req-2", "req-3", "req-4", "req-other"]


def test_r28_batch_affinity_publishes_only_on_validated_success_and_protects_lineage(monkeypatch):
    store = CacheAffinityStore(max_entries=32, ttl_seconds=300.0)
    monkeypatch.setenv("LOCUS_CACHE_AFFINITY_ENABLED", "1")
    monkeypatch.setattr(affinity_mod, "_default_store", store)

    executor = BatchItemExecutor(
        now=time.monotonic,
        job_cancel_requested=lambda _j: False,
        acquire_provider_slot=lambda _p, _m, timeout=0: None,
        release_provider_slot=lambda _s: None,
        gateway_worker_id=lambda: "w-1",
    )

    def _run_with(status: int, error=None, terminal_incomplete: bool = False):
        ctx = BatchItemContext(
            controller=None,
            job_id="job-1",
            index=0,
            item={"model": "gpt-4o", "session_id": "sess-xyz"},
            builder=lambda idx, it: SimpleNamespace(model=it["model"]),
            execute=lambda **kw: SimpleNamespace(
                status=status,
                error=error,
                terminal_incomplete=terminal_incomplete,
                usage=None,
                evidence=SimpleNamespace(value="completed" if status == 200 else "failed"),
                upstream_id="up-1",
            ),
            adapter=object(),
            target=SimpleNamespace(provider="openai", account="acct-1", base_url="https://api.openai.com"),
            credential=SimpleNamespace(credential_id="cred-v1"),
            queue_wait=1.0,
            model_for_admission="gpt-4o",
            priority=2,
            client="app-batch",
            provider="openai",
            max_background_inflight=None,
            go_authority=None,
            capacity_mode="python",
            environment="openai",
            runtime_generation=1,
            policy_generation=1,
            capacity_scope={"model": "gpt-4o", "credential_scope": "cred-v1"},
        )
        return executor.run(ctx)

    # Failed and incomplete executions MUST NOT teach the affinity store.
    r_fail = _run_with(500, error=SimpleNamespace(kind=SimpleNamespace(value="server_error"), provider_code="500"))
    assert r_fail.outcome == RequestOutcome.FAILED
    assert store.size() == 0

    r_inc = _run_with(200, terminal_incomplete=True)
    assert r_inc.outcome == RequestOutcome.UNCERTAIN
    assert store.size() == 0

    # Validated success teaches the existing CacheAffinityStore.
    r_ok = _run_with(200)
    assert r_ok.outcome == RequestOutcome.COMPLETED
    assert store.size() == 1

    recalled = store.recall_for_route(
        principal_name="app-batch",
        provider="",
        account="",
        model_key="gpt-4o",
        client_session_id="sess-xyz",
        credential_lineage="cred-v1",
    )
    assert recalled is not None
    assert recalled.provider == "openai"
    assert recalled.credential_lineage == "cred-v1"

    # Mismatched credential lineage disregards and invalidates the stale entry!
    recalled_rotated = store.recall_for_route(
        principal_name="app-batch",
        provider="",
        account="",
        model_key="gpt-4o",
        client_session_id="sess-xyz",
        credential_lineage="cred-v2",
    )
    assert recalled_rotated is None
    assert store.size() == 0

    # Explicit invalidation by provider/account/lineage removes entries.
    store.remember_route(
        principal_name="app-batch",
        provider="",
        account="",
        model_key="gpt-4o",
        client_session_id="sess-2",
        target=CacheAffinityTarget(provider="openai", account="acct-1", model_id="gpt-4o", credential_lineage="cred-v2"),
    )
    assert store.invalidate_credential_lineage(provider="openai", account="acct-1", credential_lineage="cred-v2") == 1
    assert store.size() == 0


def test_r28_foreground_headroom_protects_interactive_slots():
    # Capacity = 4, foreground reserve = 2 -> at most 2 background slots allowed.
    cfg = GatewayConfig(
        provider_id="openai",
        max_concurrent_global=4,
        max_concurrent_background=4,
        max_queue_size=0,
    )
    ctrl = AdmissionController(cfg, account="acct-1")
    guard = ForegroundHeadroomGuard(ctrl, reserve=2, enabled=True)

    p1 = guard.acquire(SimpleNamespace(job_id="batch-1", client_id="batch-1", model="gpt-4o"))
    p2 = guard.acquire(SimpleNamespace(job_id="batch-2", client_id="batch-2", model="gpt-4o"))
    assert p1 is not None and p2 is not None

    # 3rd background acquisition would violate the 2-slot foreground reserve -> rejected!
    from gateway.batch.native_common import BatchHeadroomUnavailable
    with pytest.raises(BatchHeadroomUnavailable):
        guard.acquire(SimpleNamespace(job_id="batch-3", client_id="batch-3", model="gpt-4o"))

    # Interactive (foreground) traffic can still claim the 2 reserved slots!
    fg1 = ctrl.request_admission(client="interactive-1", model="gpt-4o", priority=0)
    fg2 = ctrl.request_admission(client="interactive-2", model="gpt-4o", priority=0)
    assert fg1 is not None and fg1.is_set()
    assert fg2 is not None and fg2.is_set()

    ctrl.release("interactive-1", 0, "gpt-4o", ticket=fg1)
    ctrl.release("interactive-2", 0, "gpt-4o", ticket=fg2)
    p1.release()
    p2.release()
