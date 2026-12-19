"""Deterministic effective-cap parity traces through Python and real Go."""
import os
import shutil
import subprocess
import tempfile
import time

import pytest

from gateway.admission import AdmissionController, SharedAdmissionBudget
from gateway.config import GatewayConfig
from gateway.runtime.capacity_authority import CapacityRequest
from gateway.runtime.composition_go import build_capacity_policy_snapshot
from gateway.runtime.composition_helpers import shared_admission_policy_config
from gateway.runtime.go_capacity_authority import (
    GoCapacityAuthority, GoOperatorAuthority,
)
from tests.integration.authority.test_go_authority_live import (
    TEST_ONLY_OPERATOR_ARGS, _LiveSidecar, _binary,
)


def _config(**overrides):
    values = dict(
        provider_id="account-a", upstream="https://a.example/v1",
        upstreams={"account-b": "https://b.example/v1"},
        environment_providers={
            "account-a": "provider-a", "account-b": "provider-b"},
        max_concurrent_global=8, max_concurrent_per_client=8,
        max_concurrent_per_model=8, max_concurrent_per_credential=8,
        max_concurrent_background=0, foreground_reserve=0,
        max_queue_size=1, max_queued_per_client=1,
        provider_limits={}, client_quotas={},
    )
    values.update(overrides)
    return GatewayConfig(**values)


def _request(name, *, client="client-a", provider="provider-a",
             account="account-a", model="model-a", credential="cred-a",
             workload="foreground", priority=1):
    return CapacityRequest(
        logical_request_id=name, attempt_id="attempt-1", attempt_kind="initial",
        client_id=client, provider_id=provider, account_id=account,
        environment=account, model_id=model, workload_class=workload,
        priority=priority, idempotency_key="key-" + name,
        credential_scope=credential, worker_id="parity-worker",
    )


def _python_verdict(controller, request):
    diagnostic = {}
    ticket = controller.request_admission(
        request.client_id, request.priority, timeout=10, model=request.model_id,
        provider=request.provider_id, account=request.account_id,
        credential=request.credential_scope,
        runtime_generation=request.runtime_generation,
        result_diagnostic=diagnostic,
    )
    if ticket is None:
        return "rejected", None
    if getattr(ticket, "_was_queued", False):
        return "queued", ticket
    return "admitted", ticket


class _DurableSidecar:
    """Private durable sidecar lifecycle used for restart parity evidence."""

    def __init__(self, binary, state_dir):
        self.binary = binary
        self.state_dir = state_dir
        self.sock = os.path.join(state_dir, "capacity.sock")
        self.proc = None
        self.start()

    def start(self):
        args = [
            self.binary, "--socket", self.sock, *TEST_ONLY_OPERATOR_ARGS,
            "--durable", "--state-dir", self.state_dir,
            "--ledger-path", os.path.join(self.state_dir, "ledger.wal"),
            "--gateway-capacity", "64",
        ]
        self.proc = subprocess.Popen(
            args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        probe = GoCapacityAuthority(socket_path=self.sock, timeout_s=0.2)
        deadline = time.time() + 10
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise AssertionError(
                    "durable concurrencyd exited rc=%s" % self.proc.returncode)
            try:
                probe.snapshot()
                return
            except Exception:
                time.sleep(0.05)
        raise AssertionError("durable concurrencyd did not become ready")

    def stop(self):
        if self.proc is None:
            return
        try:
            self.proc.terminate()
            self.proc.wait(timeout=5)
        except Exception:
            self.proc.kill()
            self.proc.wait(timeout=5)
        self.proc = None


def test_settled_history_recovery_matches_fresh_python_authority(
        tmp_path_factory, monkeypatch):
    """A clean WAL replay restores the policy and admits exactly like Python."""
    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "single_identity")
    binary = _binary(tmp_path_factory)
    state_dir = tempfile.mkdtemp(prefix="locus-parity-")
    os.chmod(state_dir, 0o700)
    sidecar = _DurableSidecar(binary, state_dir)
    config = _config(max_concurrent_global=2)
    policy = build_capacity_policy_snapshot(config)
    try:
        operator = GoOperatorAuthority(socket_path=sidecar.sock, timeout_s=2)
        operator.publish_snapshot_policy(policy)
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2)
        python_config = shared_admission_policy_config(config)
        python = AdmissionController(
            python_config,
            shared_budget=SharedAdmissionBudget.from_config(python_config),
            account="account-a")

        first = _request("settled-recovery-before")
        py_verdict, py_ticket = _python_verdict(python, first)
        go_result = go.acquire(first)
        assert py_verdict == go_result.verdict == "admitted"
        python.release(first.client_id, first.priority, first.model_id,
                       ticket=py_ticket)
        assert go.release(go_result.ticket).settled
        assert python.shared_budget.snapshot()["gateway_wide"]["active"] == 0

        sidecar.stop()
        sidecar.start()

        # WAL replay must preserve the installed cap policy and settled
        # accounting. Re-publishing is unnecessary and would hide a lost
        # policy snapshot, so this worker learns the recovered revision.
        go_after_restart = GoCapacityAuthority(
            socket_path=sidecar.sock, timeout_s=2)
        health = go_after_restart.snapshot().detail
        recovered = go_after_restart.capacity()
        assert health.get("recovery_pending") is False
        assert int(recovered.get("gateway_active", -1)) == 0
        assert int(recovered.get("gateway_capacity", -1)) == 2

        fresh_python = AdmissionController(
            python_config,
            shared_budget=SharedAdmissionBudget.from_config(python_config),
            account="account-a")
        second = _request("settled-recovery-after")
        py_after, py_ticket_after = _python_verdict(fresh_python, second)
        go_after = go_after_restart.acquire(second)
        assert py_after == go_after.verdict == "admitted"
        fresh_python.release(second.client_id, second.priority,
                             second.model_id, ticket=py_ticket_after)
        assert go_after_restart.release(go_after.ticket).settled
    finally:
        sidecar.stop()
        shutil.rmtree(state_dir, ignore_errors=True)


@pytest.mark.parametrize("scope, config_changes, second_changes", [
    ("global", {"max_concurrent_global": 1}, {}),
    ("client", {
        "client_quotas": {"client-a": {"max_concurrent_requests": 1}},
    }, {"client": "client-a"}),
    ("account", {
        "client_quotas": {"account-a": {"max_concurrent_requests": 1}},
    }, {"provider": "provider-a", "account": "account-a"}),
    ("provider", {"provider_limits": {"provider-a": 1}},
     {"provider": "provider-a", "account": "account-b"}),
    ("model", {"max_concurrent_per_model": 1}, {
        "model": "model-a", "provider": "provider-a", "account": "account-a"}),
    ("credential", {"max_concurrent_per_credential": 1},
     {"credential": "cred-a", "provider": "provider-a",
      "account": "account-a"}),
    ("background", {"max_concurrent_background": 1},
     {"workload": "background", "priority": 2}),
    ("derived_provider_fairness", {
        "max_concurrent_global": 2,
    }, {"provider": "provider-a", "account": "account-b"}),
])
def test_effective_capacity_scope_trace_matches_live_go(
        scope, config_changes, second_changes, tmp_path_factory, monkeypatch):
    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "single_identity")
    config = _config(**config_changes)
    binary = _binary(tmp_path_factory)
    sidecar = _LiveSidecar(
        binary, str(tmp_path_factory.mktemp("capacity-parity") / "capacity.sock"),
        ["--gateway-capacity", "64"],
    )
    try:
        operator = GoOperatorAuthority(socket_path=sidecar.sock, timeout_s=2)
        snapshot = build_capacity_policy_snapshot(config)
        # One queue slot keeps an exhausted scope boundary deterministic and
        # lets this same trace verify promotion after the held reservation
        # settles.
        snapshot["max_queue_depth"] = 1
        snapshot["per_client_queue_limit"] = 1
        operator.publish_snapshot_policy(snapshot)
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2)
        python_config = shared_admission_policy_config(config)
        python = AdmissionController(
            python_config,
            shared_budget=SharedAdmissionBudget.from_config(python_config),
            account="account-a")

        first_changes = {}
        if scope == "background":
            first_changes = {"workload": "background", "priority": 2}
        first = _request(scope + "-first", **first_changes)
        py_first_verdict, py_first = _python_verdict(python, first)
        go_first = go.acquire(first)
        assert py_first_verdict == go_first.verdict == "admitted", scope

        second_values = {
            "client": "client-b", "provider": "provider-b",
            "account": "account-b", "model": "model-b",
            "credential": "cred-b",
        }
        second_values.update(second_changes)
        second = _request(scope + "-second", **second_values)
        py_second_verdict, py_second = _python_verdict(python, second)
        go_second = go.acquire(second)
        assert py_second_verdict == go_second.verdict, {
            "scope": scope, "python": py_second_verdict,
            "go": go_second.verdict, "go_reason": go_second.reason,
        }
        assert py_second_verdict == "queued", scope

        python.release(first.client_id, first.priority,
                       first.model_id, ticket=py_first)
        go.release(go_first.ticket)
        assert python.wait_for_admission(py_second, timeout=2)
        assert go.wait_grant(go_second.ticket, timeout_s=2)
        python.release(second.client_id, second.priority,
                       second.model_id, ticket=py_second)
        go.release(go_second.ticket)
    finally:
        sidecar.stop()


def test_global_foreground_reserve_is_shared_across_providers(
        tmp_path_factory, monkeypatch):
    """A small provider cap does not inherit the gateway reserve."""
    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "single_identity")
    config = _config(
        max_concurrent_global=4,
        foreground_reserve=2,
        provider_limits={"provider-a": 1, "provider-b": 2,
                         "provider-c": 2},
    )
    binary = _binary(tmp_path_factory)
    sidecar = _LiveSidecar(
        binary,
        str(tmp_path_factory.mktemp("foreground-reserve-parity")
            / "capacity.sock"),
        ["--gateway-capacity", "64"],
    )
    python_config = shared_admission_policy_config(config)
    python = AdmissionController(
        python_config,
        shared_budget=SharedAdmissionBudget.from_config(python_config),
        account="account-a")
    go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2)
    try:
        GoOperatorAuthority(
            socket_path=sidecar.sock, timeout_s=2
        ).publish_snapshot_policy(build_capacity_policy_snapshot(config))

        # provider-a has cap 1, below the global reserve of 2. Its first
        # background request is still eligible; provider-local capacity and
        # gateway-wide headroom are independent constraints.
        small_background = _request(
            "reserve-small-provider", provider="provider-a",
            account="account-a", workload="background", priority=2)
        py_small, py_small_ticket = _python_verdict(python, small_background)
        go_small = go.acquire(small_background)
        assert py_small == go_small.verdict == "admitted"

        background_b = _request(
            "reserve-background-b", provider="provider-b",
            account="account-b", workload="background", priority=2)
        py_background, py_background_ticket = _python_verdict(
            python, background_b)
        go_background = go.acquire(background_b)
        assert py_background == go_background.verdict == "admitted"

        foreground_c = _request(
            "reserve-foreground-c", provider="provider-c",
            account="account-c", priority=1)
        py_foreground, py_foreground_ticket = _python_verdict(
            python, foreground_c)
        go_foreground = go.acquire(foreground_c)
        assert py_foreground == go_foreground.verdict == "admitted"

        # Two gateway slots remain only as foreground reserve. Background
        # work on another provider queues until foreground work drains.
        background_b2 = _request(
            "reserve-background-b2", client="client-b",
            provider="provider-b", account="account-b",
            workload="background", priority=2)
        py_queued, py_queued_ticket = _python_verdict(python, background_b2)
        go_queued = go.acquire(background_b2)
        assert py_queued == go_queued.verdict == "queued", {
            "python": py_queued,
            "go": go_queued.verdict,
            "go_reason": go_queued.reason,
        }

        python.release(foreground_c.client_id, foreground_c.priority,
                       foreground_c.model_id, ticket=py_foreground_ticket)
        go.release(go_foreground.ticket)
        python.release(background_b.client_id, background_b.priority,
                       background_b.model_id, ticket=py_background_ticket)
        assert go.release(go_background.ticket).settled
        assert python.wait_for_admission(py_queued_ticket, timeout=2)
        assert go.wait_grant(go_queued.ticket, timeout_s=2)

        for request, ticket, result in (
                (small_background, py_small_ticket, go_small),
                (background_b2, py_queued_ticket, go_queued)):
            python.release(request.client_id, request.priority,
                           request.model_id, ticket=ticket)
            assert go.release(result.ticket).settled
    finally:
        sidecar.stop()
