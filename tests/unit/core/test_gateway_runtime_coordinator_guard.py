from types import SimpleNamespace

from gateway.lifecycle import RequestState
from gateway.runtime.coordinator_guard import handle_no_progress


class Logical:
    def __init__(self):
        self.transitions = []

    def transition(self, state, reason):
        self.transitions.append((state, reason))


def test_unclassified_local_gate_failure_stops_without_replay():
    logical = Logical()
    decision = handle_no_progress(
        logical=logical,
        result=SimpleNamespace(guard_verdict=SimpleNamespace(
            no_progress=True, classification_error=True)),
        output_committed=None,
        guard_fuse_enabled=True,
        log_entry=None,
        stub_strikes=0,
        stub_retry_budget=2,
    )
    assert decision.terminal_reason.startswith("GATEWAY_PRECOMMIT_FAILED")
    assert logical.transitions == [(
        RequestState.FAILED, "local precommit failure; no replay")]


def test_commitment_probe_failure_blocks_no_progress_replay():
    logical = Logical()

    def uncertain_commitment():
        raise OSError("wire state unavailable")

    decision = handle_no_progress(
        logical=logical,
        result=SimpleNamespace(guard_verdict=SimpleNamespace(
            no_progress=True, stub_reason="warmup")),
        output_committed=uncertain_commitment,
        guard_fuse_enabled=True,
        log_entry=None,
        stub_strikes=0,
        stub_retry_budget=3,
    )
    assert "not replayed" in decision.terminal_reason
    assert logical.transitions[0][0] is RequestState.FAILED


def test_stub_retry_budget_records_terminal_reason_and_attempt():
    logical = Logical()
    entry = SimpleNamespace(
        physical_attempts=[{}],
        stub_reason="",
        guard_disposition="",
        guard_detector="",
        guard_fingerprint="",
        guard_reason="",
    )
    decision = handle_no_progress(
        logical=logical,
        result=SimpleNamespace(guard_verdict=SimpleNamespace(
            no_progress=True, stub_reason="warmup", detector="semantic",
            disposition="stub", fingerprint="abc", guard_reason="match")),
        output_committed=lambda: False,
        guard_fuse_enabled=True,
        log_entry=entry,
        stub_strikes=0,
        stub_retry_budget=1,
    )
    assert "GATEWAY_PROVIDER_STUB" in decision.terminal_reason
    assert decision.stub_strikes == 1
    assert entry.retry_decision == "stub_budget_exhausted"
    assert entry.physical_attempts[0]["stub_reason"] == "warmup"


def test_non_terminal_no_progress_returns_to_lifecycle_retry_policy():
    logical = Logical()
    decision = handle_no_progress(
        logical=logical,
        result=SimpleNamespace(guard_verdict=SimpleNamespace(
            no_progress=True, stub_reason="warmup")),
        output_committed=lambda: False,
        guard_fuse_enabled=True,
        log_entry=None,
        stub_strikes=0,
        stub_retry_budget=3,
    )
    assert decision.terminal_reason == ""
    assert decision.stub_strikes == 1
    assert logical.transitions == []
