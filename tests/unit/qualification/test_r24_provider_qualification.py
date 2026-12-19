"""LOC-R24 tests: executable bounded provider qualification and feature-status projection."""
from __future__ import annotations

from decimal import Decimal
import json
from pathlib import Path
import pytest

from gateway.accounting.pricing import ModelPrice, PriceTable
from gateway.runtime.feature_status import build_feature_status
from gateway.runtime.operator_verification import doctor_report
from ops import qualify_live_providers as qlp
from ops.qualification import (
    ALL_CAPABILITIES,
    CapabilityQualification,
    ProviderQualificationRunner,
    ProviderQualificationSpec,
    SyntheticProviderHarness,
    classify_http_failure_origin,
)


def _spec(
    *,
    capabilities: tuple[str, ...] = ALL_CAPABILITIES,
    max_requests: int = 30,
    max_input_tokens: int = 4096,
    max_output_tokens: int = 4096,
    max_budget_usd: Decimal = Decimal("1.00"),
    deadline_seconds: float = 30.0,
) -> ProviderQualificationSpec:
    return ProviderQualificationSpec(
        release_id="rel-r24-test",
        runtime_generation=7,
        provider="synthetic-openai",
        environment="synthetic",
        account="acct-a",
        model="gpt-syn-1",
        capabilities=capabilities,
        max_requests=max_requests,
        max_input_tokens=max_input_tokens,
        max_output_tokens=max_output_tokens,
        max_budget_usd=max_budget_usd,
        deadline_seconds=deadline_seconds,
    )


def test_r24_synthetic_full_capability_matrix_verified(tmp_path: Path):
    spec = _spec()
    harness = SyntheticProviderHarness(
        provider=spec.provider,
        account=spec.account,
        model=spec.model,
        concurrency_ceiling=2,
        cache_status="HIT",
    )
    runner = ProviderQualificationRunner(spec=spec, transport=harness, mode="synthetic")
    receipt = runner.run()

    assert receipt.interrupted is False
    assert receipt.live_traffic_executed is False
    assert receipt.release_id == "rel-r24-test"
    assert receipt.runtime_generation == 7
    assert len(receipt.receipt_sha256) == 64
    assert receipt.receipt_sha256 == receipt.compute_digest()

    for cap in ALL_CAPABILITIES:
        assert receipt.capabilities[cap].status == CapabilityQualification.VERIFIED

    out = tmp_path / "receipt.json"
    receipt.write_json(out)
    loaded = json.loads(out.read_text(encoding="utf-8"))
    assert loaded["release_id"] == "rel-r24-test"
    assert loaded["runtime_generation"] == 7
    assert loaded["receipt_sha256"] == receipt.receipt_sha256


def test_r24_unsupported_capabilities_classified_honestly():
    spec = _spec(capabilities=("non_streaming_completion", "reasoning", "native_batching"))
    harness = SyntheticProviderHarness(
        provider=spec.provider,
        account=spec.account,
        model=spec.model,
        supported_capabilities={"non_streaming_completion"},
    )
    runner = ProviderQualificationRunner(
        spec=spec,
        transport=harness,
        mode="synthetic",
        declared_capabilities={"native_batching": False},
    )
    receipt = runner.run()
    assert receipt.capabilities["non_streaming_completion"].status == CapabilityQualification.VERIFIED
    assert receipt.capabilities["reasoning"].status == CapabilityQualification.UNSUPPORTED
    assert receipt.capabilities["native_batching"].status == CapabilityQualification.UNSUPPORTED
    # Declared unsupported native_batching must not waste a probe.
    assert harness.total_probes == 2


def test_r24_request_and_token_budgets_enforced():
    spec = _spec(
        capabilities=("non_streaming_completion", "streaming", "tool_calling"),
        max_requests=2,
    )
    harness = SyntheticProviderHarness(provider=spec.provider, account=spec.account, model=spec.model)
    runner = ProviderQualificationRunner(spec=spec, transport=harness, mode="synthetic")
    receipt = runner.run()

    assert receipt.interrupted is True
    assert "budget_exceeded" in (receipt.stop_reason or "")
    assert receipt.capabilities["non_streaming_completion"].status == CapabilityQualification.VERIFIED
    assert receipt.capabilities["streaming"].status == CapabilityQualification.VERIFIED
    assert receipt.capabilities["tool_calling"].status == CapabilityQualification.BLOCKED
    assert harness.total_probes == 2


def test_r24_unknown_pricing_blocks_paid_live_qualification():
    spec = _spec(capabilities=("non_streaming_completion",), max_budget_usd=Decimal("0.50"))
    harness = SyntheticProviderHarness(
        provider=spec.provider,
        account=spec.account,
        model=spec.model,
        release_id=spec.release_id,
        runtime_generation=spec.runtime_generation,
        environment=spec.environment,
    )
    runner = ProviderQualificationRunner(
        spec=spec,
        transport=harness,
        mode="live",
        authorized_live=True,
        price_catalog=None,
    )
    receipt = runner.run()
    assert receipt.interrupted is True
    assert "unknown_pricing_blocked" in (receipt.stop_reason or "")
    assert receipt.capabilities["non_streaming_completion"].status == CapabilityQualification.BLOCKED
    assert harness.total_probes == 0

    # With valid price catalog, paid live qualification computes exact Decimal cost.
    table = PriceTable(
        provider=spec.provider,
        version="v1",
        rates={spec.model: ModelPrice(input_rate=Decimal("0.00001"), output_rate=Decimal("0.00002"))},
    )
    runner_priced = ProviderQualificationRunner(
        spec=spec,
        transport=harness,
        mode="live",
        authorized_live=True,
        price_catalog=table,
    )
    receipt_priced = runner_priced.run()
    assert receipt_priced.interrupted is False
    assert receipt_priced.capabilities["non_streaming_completion"].status == CapabilityQualification.VERIFIED
    assert Decimal(receipt_priced.budget_summary["spent_usd"]) > 0


def test_r24_local_admission_429_never_misclassified_as_provider_429():
    src, origin = classify_http_failure_origin(
        429,
        headers={"X-Locus-Origin": "admission"},
        body_obj={"error": {"type": "admission_rejected", "source": "locus"}},
    )
    assert src == "locus"
    assert origin == "local_admission"

    src_p, origin_p = classify_http_failure_origin(
        429,
        headers={},
        body_obj={"error": {"type": "rate_limit_error"}},
    )
    assert src_p == "direct_provider_probe"
    assert origin_p == "provider_rate_limit"


@pytest.mark.parametrize(
    "fault_kwarg,expected_cap",
    [
        ({"inject_identity_drift": True}, "non_streaming_completion"),
        ({"inject_duplicate_dispatch": True}, "retry"),
        ({"inject_leaked_capacity": True}, "cancellation"),
    ],
)
def test_r24_invariant_violations_halt_run_and_preserve_partial_receipt(fault_kwarg, expected_cap):
    spec = _spec(capabilities=(expected_cap, "cache_telemetry"))
    harness = SyntheticProviderHarness(
        provider=spec.provider,
        account=spec.account,
        model=spec.model,
        **fault_kwarg,
    )
    runner = ProviderQualificationRunner(spec=spec, transport=harness, mode="synthetic")
    receipt = runner.run()
    assert receipt.interrupted is True
    assert "invariant_violation" in (receipt.stop_reason or "")
    assert receipt.capabilities[expected_cap].status == CapabilityQualification.FAILED
    assert receipt.capabilities["cache_telemetry"].status == CapabilityQualification.UNTESTED


def test_r24_interrupted_run_produces_valid_partial_receipt():
    spec = _spec(capabilities=("non_streaming_completion", "streaming", "tool_calling"))
    harness = SyntheticProviderHarness(
        provider=spec.provider,
        account=spec.account,
        model=spec.model,
        inject_interrupt_on="streaming",
    )
    runner = ProviderQualificationRunner(spec=spec, transport=harness, mode="synthetic")
    receipt = runner.run()
    assert receipt.interrupted is True
    assert receipt.stop_reason == "operator_interrupted"
    assert receipt.capabilities["non_streaming_completion"].status == CapabilityQualification.VERIFIED
    assert receipt.capabilities["streaming"].status == CapabilityQualification.UNTESTED
    assert receipt.capabilities["tool_calling"].status == CapabilityQualification.UNTESTED
    assert receipt.receipt_sha256 == receipt.compute_digest()


def test_r24_live_mode_requires_explicit_authorization():
    spec = _spec(capabilities=("non_streaming_completion",))
    harness = SyntheticProviderHarness(provider=spec.provider, account=spec.account, model=spec.model)
    with pytest.raises(PermissionError):
        ProviderQualificationRunner(spec=spec, transport=harness, mode="live", authorized_live=False)

    # CLI refuses live without both --authorize-live-traffic and matching --confirm-live-budget.
    assert qlp.main(["--execute", "--mode", "live", "--provider", "openai", "--model", "gpt-4o"]) == 2
    assert qlp.main([
        "--execute", "--mode", "live", "--provider", "openai", "--model", "gpt-4o",
        "--authorize-live-traffic", "--max-budget-usd", "0.50", "--confirm-live-budget", "1.00",
    ]) == 2


def test_r24_cli_synthetic_execution_end_to_end(tmp_path: Path):
    out = tmp_path / "syn.json"
    rc = qlp.main([
        "--execute",
        "--mode", "synthetic",
        "--release-id", "rel-cli-test",
        "--runtime-generation", "4",
        "--output", str(out),
    ])
    assert rc == 0
    data = json.loads(out.read_text(encoding="utf-8"))
    assert data["mode"] == "synthetic"
    assert data["live_traffic_executed"] is False
    assert data["release_id"] == "rel-cli-test"
    assert data["runtime_generation"] == 4
    assert data["capabilities"]["non_streaming_completion"]["status"] == "verified"


def test_r24_unified_feature_status_projection_and_doctor():
    class _Cfg:
        client_identity_mode = "authenticated"
        client_key_mode = "hybrid"
        transport_backend = "python"
        adaptive_capacity_mode = "shadow"
        microbatch_enabled = False
        cache_affinity_ttl_seconds = 300.0

    proj = build_feature_status(
        active_config=_Cfg(),
        batch_policy={"enabled": True, "native_providers": ["openai"]},
    )
    assert proj["native_batch"]["implemented"] is True
    assert proj["native_batch"]["enabled"] is True
    assert proj["native_batch"]["synthetic_qualification"] == "pending"
    assert proj["native_batch"]["live_qualification"] == "pending"
    assert proj["microbatch"]["enabled"] is False
    assert proj["vector_transport"]["enabled"] is False
    assert proj["authenticated_credentials"]["enabled"] is True

    doctor = doctor_report(
        status={"feature_status": proj},
        observed_at="2026-12-02T00:00:00Z",
    )
    assert doctor["feature_status"]["native_batch"]["implemented"] is True
    assert doctor["checks"]["live_provider_qualification"]["status"] == "UNKNOWN"
    assert "pending explicit authorization" in doctor["checks"]["live_provider_qualification"]["summary"]


def test_r31_011_serving_target_preflight_and_model_drift():
    from ops.qualification.provider_budget import InvariantViolationError
    from ops.qualification.provider_cases import ProbeResponse, _check_identity_drift
    from ops.qualification.provider_runner import verify_serving_target

    spec = _spec(capabilities=("non_streaming_completion",))
    # Mismatched release_id blocks before any probe is dispatched.
    harness = SyntheticProviderHarness(
        provider=spec.provider,
        account=spec.account,
        model=spec.model,
        release_id="wrong-release",
        runtime_generation=spec.runtime_generation,
        environment=spec.environment,
    )
    runner = ProviderQualificationRunner(
        spec=spec,
        transport=harness,
        mode="live",
        authorized_live=True,
        fallback_max_cost_per_request_usd=Decimal("0.01"),
    )
    receipt = runner.run()
    assert receipt.interrupted is True
    assert "serving_target_preflight_failed" in (receipt.stop_reason or "")
    assert harness.total_probes == 0

    # Mismatched model in status fails verify_serving_target.
    try:
        verify_serving_target(
            spec,
            {
                "release_id": spec.release_id,
                "runtime_generation": spec.runtime_generation,
                "environments": {
                    spec.environment: {
                        "provider_id": spec.provider,
                        "account": spec.account,
                        "models": ["other-model"],
                    }
                },
            },
        )
        assert False, "expected model mismatch"
    except InvariantViolationError as exc:
        assert "not configured" in str(exc)

    # Model drift on response raises InvariantViolationError.
    drifted = ProbeResponse(
        status_code=200,
        headers={},
        body_bytes=b"{}",
        latency_ms=1.0,
        source_component="synthetic",
        observed_provider=spec.provider,
        observed_account=spec.account,
        observed_model="wrong-model",
    )
    try:
        _check_identity_drift(drifted, spec.provider, spec.account, expected_model=spec.model)
        assert False, "expected model drift"
    except InvariantViolationError as exc:
        assert "model identity drift" in str(exc)


def test_r31_012_uncertain_liability_retained_on_exception_drift_and_missing_usage():
    from ops.qualification.provider_budget import BudgetExceededError, QualificationBudgetGuard
    from ops.qualification.provider_cases import ProbeResponse, run_capability_case

    class _FlakyTransport:
        def __init__(self, mode: str) -> None:
            self.mode = mode

        def query_capacity(self):
            from ops.qualification.provider_cases import CapacityObservation
            return CapacityObservation(known=True, active_permits=0)

        def send_probe(self, **kwargs):
            if self.mode == "raise":
                raise OSError("connection reset after write")
            if self.mode == "missing_usage":
                return ProbeResponse(
                    status_code=200,
                    headers={},
                    body_bytes=b'{"choices":[{"message":{"content":"ok"}}]}',
                    latency_ms=1.0,
                    source_component="synthetic_provider",
                    observed_provider="p1",
                    observed_account="a1",
                    observed_model="m1",
                )
            raise AssertionError("unexpected mode")

    # Post-dispatch exception retains uncertain cost AND tokens.
    guard1 = QualificationBudgetGuard(
        provider="p1",
        model="m1",
        max_requests=5,
        max_input_tokens=100,
        max_output_tokens=100,
        max_budget_usd=Decimal("0.05"),
        deadline_seconds=30.0,
        mode="live",
        fallback_max_cost_per_request_usd=Decimal("0.03"),
    )
    try:
        run_capability_case(
            capability="non_streaming_completion",
            provider="p1",
            environment="p1",
            account="a1",
            model="m1",
            declared_capabilities=None,
            transport=_FlakyTransport("raise"),
            budget=guard1,
        )
        assert False, "expected OSError"
    except OSError:
        pass
    assert guard1.retained_uncertain_usd == Decimal("0.03")
    assert guard1.retained_uncertain_input_tokens > 0
    assert guard1.retained_uncertain_output_tokens >= 32
    # Second probe cannot spend past retained uncertain cost.
    try:
        guard1.reserve(estimated_input_tokens=10, estimated_output_tokens=10)
        assert False, "expected BudgetExceededError due to retained uncertain cost"
    except BudgetExceededError:
        pass

    # 200 OK with missing usage retains uncertain liability instead of settling 0.
    guard2 = QualificationBudgetGuard(
        provider="p1",
        model="m1",
        max_requests=5,
        max_input_tokens=200,
        max_output_tokens=200,
        max_budget_usd=Decimal("0.10"),
        deadline_seconds=30.0,
        mode="live",
        fallback_max_cost_per_request_usd=Decimal("0.02"),
    )
    run_capability_case(
        capability="non_streaming_completion",
        provider="p1",
        environment="p1",
        account="a1",
        model="m1",
        declared_capabilities=None,
        transport=_FlakyTransport("missing_usage"),
        budget=guard2,
    )
    assert guard2.retained_uncertain_usd == Decimal("0.02")
    assert guard2.retained_uncertain_input_tokens > 0


def test_r31_013_014_concurrency_requires_authoritative_occupancy_and_allows_queued_completions():
    from ops.qualification.provider_budget import QualificationBudgetGuard
    from ops.qualification.provider_cases import CapacityObservation, ProbeResponse, run_capability_case

    # Transport without max_observed_active MUST return BLOCKED (never completion-count fallback).
    class _NoOccupancyTransport:
        def query_capacity(self):
            return CapacityObservation(known=False, active_permits=None)

        def send_probe(self, **kwargs):
            return ProbeResponse(
                status_code=200,
                headers={},
                body_bytes=b'{"choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":4,"completion_tokens":2}}',
                latency_ms=1.0,
                source_component="synthetic_provider",
                observed_provider="p1",
                observed_account="a1",
                observed_model="m1",
            )

    guard = QualificationBudgetGuard(
        provider="p1", model="m1", max_requests=10,
        max_input_tokens=500, max_output_tokens=500,
        max_budget_usd=Decimal("1.00"), deadline_seconds=30.0, mode="synthetic",
    )
    res_blocked = run_capability_case(
        capability="concurrency",
        provider="p1", environment="p1", account="a1", model="m1",
        declared_capabilities=None, transport=_NoOccupancyTransport(),
        budget=guard, concurrency_ceiling=2,
    )
    assert res_blocked.status == CapabilityQualification.BLOCKED

    # Transport with authoritative max_observed_active=2 and 3 queued completions -> VERIFIED!
    class _QueuedOccupancyTransport(_NoOccupancyTransport):
        max_observed_active = 2

    res_queued = run_capability_case(
        capability="concurrency",
        provider="p1", environment="p1", account="a1", model="m1",
        declared_capabilities=None, transport=_QueuedOccupancyTransport(),
        budget=guard, concurrency_ceiling=2,
    )
    assert res_queued.status == CapabilityQualification.VERIFIED
    assert res_queued.evidence["succeeded"] == 3
    assert res_queued.evidence["max_observed_active"] == 2
