"""LOC-R29 tests: incremental prefix characterization, cooperative context, compaction, and preservation."""
from __future__ import annotations

from decimal import Decimal
import pytest

from gateway.context.characterization import characterize_request_context
from gateway.context.client_contract import (
    ArtifactAccessDeniedError,
    ClientArtifactStore,
    ContextSegment,
    ImmutablePrefixContextBuilder,
    compress_tool_output,
    deduplicate_file_read,
)
from gateway.context.compaction_advice import (
    CompactionAction,
    ContextForecast,
    evaluate_compaction_advice,
)
from gateway.context.prefix_identity import longest_common_prefix_checkpoint
from gateway.context.preservation import (
    CachePreservationPolicy,
    SessionPauseTracker,
    evaluate_preservation_eligibility,
)
from gateway.providers.types import provider_cache_capabilities_for
from gateway.router.cache_economics import CachePricingRates


def test_r29_prefix_characterization_append_vs_early_system_mutation():
    base_req = {
        "model": "gpt-4o",
        "tools": [{"type": "function", "function": {"name": "read_file"}}],
        "messages": [
            {"role": "system", "content": "Follow project laws."},
            {"role": "user", "content": "Turn 1"},
            {"role": "assistant", "content": "Reply 1"},
        ],
    }
    appended_req = {
        **base_req,
        "messages": base_req["messages"] + [{"role": "user", "content": "Turn 2"}],
    }
    mutated_sys_req = {
        **base_req,
        "messages": [
            {"role": "system", "content": "Follow project laws. Timestamp=2026-12-02T10:00:00Z"},
            {"role": "user", "content": "Turn 1"},
            {"role": "assistant", "content": "Reply 1"},
        ],
    }

    c1 = characterize_request_context(base_req, principal_id="app-a", session_id="s1")
    c2 = characterize_request_context(appended_req, principal_id="app-a", session_id="s1")
    c3 = characterize_request_context(mutated_sys_req, principal_id="app-a", session_id="s1")

    # Appending Turn 2 preserves all prior checkpoints!
    common_append = longest_common_prefix_checkpoint(c1, c2)
    assert common_append is not None
    assert common_append.index == len(c1.prefix_checkpoints) - 1
    assert common_append.cumulative_tokens == c1.estimated_input_tokens

    # Mutating early system instruction invalidates downstream checkpoints!
    common_mut = longest_common_prefix_checkpoint(c1, c3)
    assert common_mut is not None
    assert common_mut.index < len(c1.prefix_checkpoints) - 1
    assert common_mut.kind == "tools"


def test_r29_immutable_prefix_break_diagnostic_and_tool_compression():
    builder = ImmutablePrefixContextBuilder()
    s_sys = builder.append_segment(segment_id="sys", kind="system", content="laws " * 200, seal=True)
    s_tools = builder.append_segment(segment_id="tools", kind="tools", content="schema " * 200, seal=True)
    s_hist = builder.append_segment(segment_id="hist", kind="history", content="turns " * 400, seal=True)

    mutated = (
        ContextSegment(segment_id="sys", kind="system", content_digest="changed", token_count=s_sys.token_count, sealed=True),
        s_tools,
        s_hist,
    )
    diag = builder.detect_prefix_break(mutated)
    assert diag is not None
    assert diag.segment == "sys"
    assert diag.affected_prefix_tokens == s_sys.token_count + s_tools.token_count + s_hist.token_count

    # Deterministic tool output shrinking preserves errors + exit status + recovery ref!
    store = ClientArtifactStore()
    raw_log = "\n".join(
        [f"step {i}: ok" for i in range(60)]
        + ["ERROR: undefined symbol foo at main.c:42"]
        + [f"step {i}: ok" for i in range(61, 120)]
    )
    comp = compress_tool_output(
        raw_log, store=store, principal_id="app-a", workspace_id="ws-1", exit_code=2
    )
    assert "ERROR: undefined symbol foo" in comp.representation
    assert "exit_status=2" in comp.representation
    assert comp.retained_tokens < comp.original_tokens
    assert store.recover_original_tool_result(
        comp.artifact_reference, principal_id="app-a", workspace_id="ws-1"
    ) == raw_log
    assert "ERROR: undefined symbol foo" in (
        store.recover_artifact(comp.artifact_reference, 60, 62, principal_id="app-a", workspace_id="ws-1") or ""
    )


def test_r29_repeated_file_read_dedup_respects_compacted_context():
    store = ClientArtifactStore()
    text = "line1\nline2\nline3\n" * 50
    rep1, d1, ref1 = deduplicate_file_read(
        file_path="gateway/router/resolver.py",
        content=text,
        start_line=1,
        end_line=150,
        turn_number=10,
        prior_reads={},
        active_context_min_turn=1,
        store=store,
        principal_id="app-a",
        workspace_id="ws-1",
    )
    assert d1 is False and rep1 == text

    import hashlib
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    prior = {("ws-1", "gateway/router/resolver.py", 1, 150): (digest, 10, ref1)}

    # Turn 10 is still in active context (min_turn=1) -> deduplicated!
    rep2, d2, _ = deduplicate_file_read(
        file_path="gateway/router/resolver.py",
        content=text,
        start_line=1,
        end_line=150,
        turn_number=15,
        prior_reads=prior,
        active_context_min_turn=1,
        store=store,
        principal_id="app-a",
        workspace_id="ws-1",
    )
    assert d2 is True and "unchanged since turn 10" in rep2

    # Turn 10 was compacted away (min_turn=12) -> MUST NOT deduplicate!
    rep3, d3, _ = deduplicate_file_read(
        file_path="gateway/router/resolver.py",
        content=text,
        start_line=1,
        end_line=150,
        turn_number=20,
        prior_reads=prior,
        active_context_min_turn=12,
        store=store,
        principal_id="app-a",
        workspace_id="ws-1",
    )
    assert d3 is False and rep3 == text


def test_r29_compaction_economics_and_safety():
    rates = CachePricingRates(
        input_per_token=Decimal("0.00000015"),
        cache_read_per_token=Decimal("0.000000003"),
        output_per_token=Decimal("0.00000060"),
    )
    # 1. Near context limit -> COMPACT_REQUIRED regardless of economics.
    adv_req = evaluate_compaction_advice(
        ContextForecast(
            current_tokens=180_000,
            context_limit=200_000,
            expected_next_turn_growth=10_000,
            expected_remaining_turns=10,
            expected_cache_survival=0.95,
            estimated_compacted_tokens=80_000,
        ),
        rates=rates,
    )
    assert adv_req.action == CompactionAction.COMPACT_REQUIRED
    assert adv_req.context_safety_required is True

    # 2. Few remaining turns with warm cache -> RETAIN is cheaper than cold rebuild!
    adv_retain = evaluate_compaction_advice(
        ContextForecast(
            current_tokens=120_000,
            context_limit=200_000,
            expected_next_turn_growth=2_000,
            expected_remaining_turns=5,
            expected_cache_survival=0.98,
            estimated_compacted_tokens=60_000,
        ),
        rates=rates,
    )
    assert adv_retain.action == CompactionAction.RETAIN
    assert adv_retain.keep_expected_cost_usd < adv_retain.compact_expected_cost_usd


def test_r29_cache_preservation_disabled_by_default_and_gates_enforced():
    caps_oauth = provider_cache_capabilities_for("anthropic", auth_mode="oauth")
    assert caps_oauth.synthetic_refresh_permitted is False

    # Disabled by default
    d_off = evaluate_preservation_eligibility(
        policy=CachePreservationPolicy(),
        provider_caps=caps_oauth,
        client_opted_in=True,
        pause_elapsed_seconds=60.0,
        session_profile=None,
        expected_reusable_tokens=100_000,
        residency_confidence=0.9,
        avoided_rebuild_cost_usd=Decimal("0.05"),
        refresh_cost_usd=Decimal("0.001"),
    )
    assert d_off.eligible is False

    # Enabled policy still blocks Claude OAuth/subscription and exhausted budgets!
    t = [0.0]
    tracker = SessionPauseTracker(clock=lambda: t[0])
    tracker.record_turn_completed("s1")
    t[0] = 60.0
    prof = tracker.record_turn_completed("s1")
    assert prof.estimated_return_probability == 1.0

    pol = CachePreservationPolicy(
        enabled=True,
        max_requests_per_session=2,
        max_daily_requests=10,
        max_daily_cost_usd=Decimal("0.10"),
        minimum_expected_reusable_tokens=10_000,
        minimum_residency_confidence=0.5,
    )
    # Blocked by OAuth provider capability
    assert evaluate_preservation_eligibility(
        policy=pol,
        provider_caps=caps_oauth,
        client_opted_in=True,
        pause_elapsed_seconds=120.0,
        session_profile=prof,
        expected_reusable_tokens=100_000,
        residency_confidence=0.9,
        avoided_rebuild_cost_usd=Decimal("0.05"),
        refresh_cost_usd=Decimal("0.001"),
    ).eligible is False

    # Permitted when native refresh supported, headroom available, budget available, and positive net benefit
    from gateway.providers.types import ProviderCacheCapabilities
    caps_native = ProviderCacheCapabilities(native_cache_refresh=True, synthetic_refresh_permitted=False)
    d_ok = evaluate_preservation_eligibility(
        policy=pol,
        provider_caps=caps_native,
        client_opted_in=True,
        pause_elapsed_seconds=120.0,
        session_profile=prof,
        expected_reusable_tokens=100_000,
        residency_confidence=0.9,
        avoided_rebuild_cost_usd=Decimal("0.05"),
        refresh_cost_usd=Decimal("0.001"),
        foreground_headroom_available=True,
    )
    assert d_ok.eligible is True and d_ok.mechanism == "native_refresh"

    # Suspended when foreground headroom unavailable or budget exhausted
    assert evaluate_preservation_eligibility(
        policy=pol,
        provider_caps=caps_native,
        client_opted_in=True,
        pause_elapsed_seconds=120.0,
        session_profile=prof,
        expected_reusable_tokens=100_000,
        residency_confidence=0.9,
        avoided_rebuild_cost_usd=Decimal("0.05"),
        refresh_cost_usd=Decimal("0.001"),
        foreground_headroom_available=False,
    ).eligible is False
    assert evaluate_preservation_eligibility(
        policy=pol,
        provider_caps=caps_native,
        client_opted_in=True,
        pause_elapsed_seconds=120.0,
        session_profile=prof,
        expected_reusable_tokens=100_000,
        residency_confidence=0.9,
        avoided_rebuild_cost_usd=Decimal("0.05"),
        refresh_cost_usd=Decimal("0.001"),
        session_requests_used=2,
    ).eligible is False
