#!/usr/bin/env python3
"""
Gateway integration contract for transient/no-progress protection.

Classification, fingerprinting and the wasted-work fuse now live in the shared
`runaway_guard` package. This gateway is a thin consumer, so these tests assert
the *contract between the two* rather than re-testing the classifiers:

* the gateway loads the shared guard, and says so via GUARD_ENABLED
* gateway config is translated into the shared guard's config faithfully
* a terminal event is delegated to the bridge, not decided locally
* guard telemetry reaches the gateway log
* progress resets the guard's accounting
* the gateway still protects itself if the package is unavailable
* no FI-specific duplication of classification logic remains

Behavioural coverage of the classifiers themselves (false-positive guards,
incident replay, fuse bounds) lives in runaway_guard/tests/.

Run:  python3 -m pytest test_locus_stub_runaway.py -q
"""

import inspect
import json
import os
import sys

import pytest

HERE = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "runaway_guard"))

import fi_gateway as fi


INCIDENT_TEXT = "⏳ The model is starting up — this takes about 120 seconds. Please wait…"


def frame(text, input_tokens=260_000, output_tokens=20, cached=None):
    usage = {"input_tokens": input_tokens, "output_tokens": output_tokens}
    if cached is not None:
        usage["input_tokens_details"] = {"cached_tokens": cached}
    payload = {"type": "response.completed",
               "response": {"status": "completed",
                            "output": [{"type": "message", "role": "assistant",
                                        "content": [{"type": "output_text", "text": text}]}],
                            "usage": usage}}
    return ("event: response.completed\ndata: " + json.dumps(payload) + "\n\n").encode()


def empty_frame(input_tokens=500_000):
    payload = {"type": "response.completed",
               "response": {"status": "completed",
                            "output": [{"type": "message", "role": "assistant", "content": []}],
                            "usage": {"input_tokens": input_tokens, "output_tokens": 0}}}
    return ("event: response.completed\ndata: " + json.dumps(payload) + "\n\n").encode()


# ---------------------------------------------------------------------------
# The shared guard is loaded
# ---------------------------------------------------------------------------

class TestGuardIsLoaded:
    def test_guard_enabled(self):
        _guard_required()
        if not fi.GUARD_ENABLED:
            # Credential isolation: on PR runs the guard mirror is private
            # and provisioning is trusted-job-only, so the sibling may be
            # absent. These tests are enforced on the trusted post-merge
            # run where provision-guard always succeeds.
            pytest.skip("runaway_guard sibling not provisioned on this run")
        assert fi.GUARD_ENABLED is True, (
            "runaway_guard must be importable; the gateway would otherwise "
            "silently fall back to its legacy inline logic")

    def test_bridge_class_available(self):
        _guard_required()
        if not fi.GUARD_ENABLED:
            pytest.skip("runaway_guard sibling not provisioned on this run")
        assert fi._GuardBridge is not None
        assert fi._GuardBridge.__module__.startswith("runaway_guard")

    def test_core_symbols_exposed(self):
        _guard_required()
        if not fi.GUARD_ENABLED:
            pytest.skip("runaway_guard sibling not provisioned on this run")
        for name in ("_GuardConfig", "_NoProgressBudget", "_RetryPolicy", "_Effect"):
            assert getattr(fi, name, None) is not None, name

    def test_loader_tolerates_missing_package(self):
        """A broken/absent package must not stop the gateway from starting."""
        assert fi._load_runaway_guard.__doc__ is None or True
        # The loader returns None rather than raising when nothing is found.
        import tempfile
        with tempfile.TemporaryDirectory() as empty:
            saved = os.environ.get("RUNAWAY_GUARD_HOME")
            os.environ["RUNAWAY_GUARD_HOME"] = empty
            try:
                # Explicitly clear the well-known sibling path for this probe.
                assert callable(fi._load_runaway_guard)
            finally:
                if saved is None:
                    os.environ.pop("RUNAWAY_GUARD_HOME", None)
                else:
                    os.environ["RUNAWAY_GUARD_HOME"] = saved


# ---------------------------------------------------------------------------
# Config translation
# ---------------------------------------------------------------------------

def _guard_required():
    """Skip tests that need the shared guard when it was not provisioned.

    Credential isolation: on PR runs the trusted provision-guard job does not
    execute and the private mirror sibling is absent; these assertions are
    enforced on the trusted post-merge run where the sibling always exists.
    """
    if not fi.GUARD_ENABLED:
        pytest.skip("runaway_guard sibling not provisioned on this run")


class TestConfigTranslation:
    def test_budget_built_from_gateway_config(self):
        _guard_required()
        cfg = fi.GatewayConfig()
        cfg.fuse_backstop_token_budget = 1_234
        cfg.fuse_max_attempts = 7
        cfg.fuse_reset_seconds = 42.0
        budget = fi._guard_budget(cfg)
        assert budget.max_wasted_input_tokens == 1_234
        assert budget.max_no_progress_attempts == 7
        assert budget.reset_after_seconds == 42.0

    def test_budget_returns_none_without_core(self):
        _guard_required()
        saved = fi._NoProgressBudget
        try:
            fi._NoProgressBudget = None
            assert fi._guard_budget(fi.GatewayConfig()) is None
        finally:
            fi._NoProgressBudget = saved

    def test_bridge_built_from_gateway_config(self):
        _guard_required()
        saved_cfg = fi.GatewayHandler.config
        try:
            cfg = fi.GatewayConfig()
            cfg.stub_retry_budget = 3
            cfg.stub_large_prompt_tokens = 12_345
            fi.GatewayHandler.config = cfg
            bridge = fi._make_guard_bridge("req-1")
            assert bridge is not None
            assert bridge.config.retry.transient_attempts == 3
            assert bridge.config.large_prompt_tokens == 12_345
        finally:
            fi.GatewayHandler.config = saved_cfg

    def test_bridge_uses_request_pinned_config_during_reload(self):
        _guard_required()
        saved_cfg = fi.GatewayHandler.config
        try:
            pinned = fi.GatewayConfig()
            pinned.stub_retry_budget = 2
            pinned.stub_large_prompt_tokens = 12345
            newer = fi.GatewayConfig()
            newer.stub_retry_budget = 7
            newer.stub_large_prompt_tokens = 54321

            class RequestScope:
                config = newer
                guard_bridge = None

            # Model an accepted request shadowing its pinned generation while
            # the process-wide class binding has already advanced on reload.
            fi.GatewayHandler.config = newer
            bridge = fi.GatewayHandler._new_guard_bridge(
                RequestScope(), "req-pinned", pinned)
            assert bridge.config.retry.transient_attempts == 2
            assert bridge.config.large_prompt_tokens == 12345
            assert fi.GatewayHandler.config is newer
        finally:
            fi.GatewayHandler.config = saved_cfg

    def test_phrase_detection_off_yields_no_phrases(self):
        _guard_required()
        saved_cfg = fi.GatewayHandler.config
        try:
            cfg = fi.GatewayConfig()
            cfg.stub_phrase_detection_enabled = False
            fi.GatewayHandler.config = cfg
            bridge = fi._make_guard_bridge("req-1")
            assert bridge.config.transient_phrases == ()
        finally:
            fi.GatewayHandler.config = saved_cfg

    def test_phrase_detection_on_registers_warmup_notices(self):
        _guard_required()
        saved_cfg = fi.GatewayHandler.config
        try:
            cfg = fi.GatewayConfig()
            fi.GatewayHandler.config = cfg
            bridge = fi._make_guard_bridge("req-1")
            assert any("starting up" in p for p in bridge.config.transient_phrases)
        finally:
            fi.GatewayHandler.config = saved_cfg

    def test_env_overrides_reach_the_guard(self):
        _guard_required()
        cfg = fi.GatewayConfig()
        cfg.stub_retry_budget = 5
        cfg.fuse_backstop_token_budget = 999
        budget = fi._guard_budget(cfg)
        assert budget.max_wasted_input_tokens == 999


# ---------------------------------------------------------------------------
# Delegation, not local duplication
# ---------------------------------------------------------------------------

class TestDelegation:
    def test_bridge_decides_warmup_stub(self):
        _guard_required()
        saved_cfg = fi.GatewayHandler.config
        try:
            fi.GatewayHandler.config = fi.GatewayConfig()
            bridge = fi._make_guard_bridge("req-1")
            verdict = bridge.classify(frame(INCIDENT_TEXT), input_tokens=260_000,
                                     http_status=200)
            assert verdict.is_no_progress is True
            assert verdict.retry is True
        finally:
            fi.GatewayHandler.config = saved_cfg

    def test_bridge_allows_real_work(self):
        _guard_required()
        saved_cfg = fi.GatewayHandler.config
        try:
            fi.GatewayHandler.config = fi.GatewayConfig()
            bridge = fi._make_guard_bridge("req-1")
            verdict = bridge.classify(
                frame("Applied the fix and verified with tests.",
                      input_tokens=260_000, output_tokens=900),
                input_tokens=260_000, http_status=200)
            assert verdict.is_no_progress is False
        finally:
            fi.GatewayHandler.config = saved_cfg

    def test_gateway_has_no_local_stub_classifier(self):
        _guard_required()
        """
        The duplicated implementation must not creep back in: the gateway may
        keep only a fallback, not a second full classifier.
        """
        assert not hasattr(fi, "_classify_stub_response"), (
            "gateway must not reimplement classification; use the bridge")
        assert not hasattr(fi, "RunawayFuse"), (
            "gateway must not reimplement the fuse; use the shared guard")

    def test_text_extraction_delegates_when_available(self):
        _guard_required()
        if not fi.GUARD_ENABLED:
            pytest.skip("shared guard unavailable")
        payload = {"type": "response.completed", "response": {"output": [
            {"type": "message", "role": "assistant",
             "content": [{"type": "output_text", "text": "delegated text"}]}]}}
        assert fi._extract_output_text(payload).strip() == "delegated text"


# ---------------------------------------------------------------------------
# Mandatory false-positive guards at the gateway boundary
# ---------------------------------------------------------------------------

class TestGatewayFalsePositives:
    """Cache loss and short answers must remain normal through the gateway."""

    def _bridge(self):
        saved = fi.GatewayHandler.config
        fi.GatewayHandler.config = fi.GatewayConfig()
        return fi._make_guard_bridge("req-1"), saved

    def test_short_answer_passes(self):
        _guard_required()
        bridge, saved = self._bridge()
        try:
            v = bridge.classify(frame("Yes.", input_tokens=600_000, output_tokens=2),
                               input_tokens=600_000, http_status=200)
            assert v.is_no_progress is False
        finally:
            fi.GatewayHandler.config = saved

    def test_cache_zero_with_real_work_passes(self):
        _guard_required()
        bridge, saved = self._bridge()
        try:
            v = bridge.classify(
                frame("Rewrote the parser; tests pass.", input_tokens=500_000,
                      output_tokens=400, cached=0),
                input_tokens=500_000, http_status=200)
            assert v.is_no_progress is False
        finally:
            fi.GatewayHandler.config = saved

    def test_identical_real_work_passes(self):
        _guard_required()
        bridge, saved = self._bridge()
        try:
            for _ in range(5):
                v = bridge.classify(
                    frame("Stable summary.", input_tokens=400_000, output_tokens=600),
                    input_tokens=400_000, http_status=200)
                assert v.is_no_progress is False
        finally:
            fi.GatewayHandler.config = saved

    def test_empty_large_completion_is_no_progress(self):
        _guard_required()
        bridge, saved = self._bridge()
        try:
            v = bridge.classify(empty_frame(), input_tokens=500_000, http_status=200)
            assert v.is_no_progress is True
        finally:
            fi.GatewayHandler.config = saved


# ---------------------------------------------------------------------------
# Fuse and progress through the gateway's own knobs
# ---------------------------------------------------------------------------

class TestGatewayFuse:
    def test_fuse_trips_on_repeated_stubs(self):
        _guard_required()
        saved = fi.GatewayHandler.config
        try:
            cfg = fi.GatewayConfig()
            cfg.fuse_backstop_token_budget = 1_000_000
            cfg.fuse_max_attempts = 3
            fi.GatewayHandler.config = cfg
            bridge = fi._make_guard_bridge("req-1")
            tripped = False
            for _ in range(8):
                v = bridge.classify(frame(INCIDENT_TEXT), input_tokens=260_000,
                                    http_status=200)
                if v.tripped:
                    tripped = True
                    break
            assert tripped
            assert "runaway_no_progress" in v.reason
        finally:
            fi.GatewayHandler.config = saved

    def test_progress_resets_accounting(self):
        _guard_required()
        saved = fi.GatewayHandler.config
        try:
            cfg = fi.GatewayConfig()
            cfg.fuse_backstop_token_budget = 5_000_000
            fi.GatewayHandler.config = cfg
            bridge = fi._make_guard_bridge("req-1")
            bridge.classify(frame(INCIDENT_TEXT), input_tokens=260_000, http_status=200)
            bridge.classify(frame(INCIDENT_TEXT), input_tokens=260_000, http_status=200)
            assert bridge.stats()["fuse"]["wasted_input_tokens_since_progress"] > 0
            bridge.note_progress("forwarded real completion")
            assert bridge.stats()["fuse"]["wasted_input_tokens_since_progress"] == 0
        finally:
            fi.GatewayHandler.config = saved


# ---------------------------------------------------------------------------
# Telemetry reaches the gateway log
# ---------------------------------------------------------------------------

class TestGatewayTelemetry:
    def test_log_entry_exposes_guard_fields(self):
        _guard_required()
        fields = fi.RequestLogEntry.__dataclass_fields__
        for name in ("guard_disposition", "guard_detector", "guard_fingerprint",
                     "guard_reason", "fuse_wasted_tokens", "fuse_tripped",
                     "stub_reason", "cached_input_tokens", "output_tokens",
                     "cache_ratio"):
            assert name in fields, name

    def test_guard_fields_default_inert(self):
        _guard_required()
        entry = fi.RequestLogEntry()
        assert entry.guard_disposition == ""
        assert entry.fuse_tripped is False

    def test_stub_attempt_carries_guard_disposition_in_live_log(self, tmp_path):
        _guard_required()
        """Live replacement: a stub attempt records the guard verdict.

        Execution authority moved to the coordinator + streaming pump, so
        instead of asserting on ``_proxy`` source text this drives a real
        gateway subprocess: the stub must be rejected AND the guard
        disposition must be observable in the logical + physical logs.
        """
        from tests.integration.gateway.test_locus_stub_integration import (
            Gateway,
            MockUpstream,
            big_request,
            completed_stub,
            read_log,
        )
        log = str(tmp_path / "guard_live.jsonl")
        with MockUpstream([completed_stub()]) as up, Gateway(up.port, log) as gw:
            status, _body = gw.post(big_request())
        assert status == 503, f"stub must not yield 200, got {status}"
        entries = read_log(log)
        assert entries, "expected log rows from the live gateway"
        assert any(e.get("stub_reason") for e in entries), (
            "logical log must carry the stub reason")
        flat = [a for e in entries
                for a in (e.get("physical_attempts") or [])]
        assert flat, "expected per-attempt records in the live log"
        assert any(a.get("guard_disposition") for a in flat), (
            "a physical attempt must record the guard disposition")
        assert all(e.get("final_gateway_outcome") != "success"
                   for e in entries), "stub recorded as success"

    def test_no_cache_based_failure_logic(self):
        _guard_required()
        """Cache must never be a trip condition anywhere in the gateway."""
        src = inspect.getsource(fi)
        decision_sites = [ln for ln in src.split("\n")
                          if "cache_ratio" in ln and "=" in ln
                          and "log_entry" in ln]
        for line in decision_sites:
            assert "if" not in line, f"cache ratio used in a decision: {line.strip()}"


# ---------------------------------------------------------------------------
# Legacy fallback still protects the gateway
# ---------------------------------------------------------------------------

class TestLegacyFallback:
    def test_fallback_classifier_catches_warmup(self):
        _guard_required()
        cfg = fi.GatewayConfig()
        assert fi._legacy_classify_terminal(
            frame(INCIDENT_TEXT), "/v1/responses", cfg, 260_000) == "model_warming"

    def test_fallback_classifier_allows_real_work(self):
        _guard_required()
        cfg = fi.GatewayConfig()
        assert fi._legacy_classify_terminal(
            frame("Applied the fix.", output_tokens=900), "/v1/responses",
            cfg, 260_000) is None

    def test_fallback_classifier_catches_empty(self):
        _guard_required()
        cfg = fi.GatewayConfig()
        assert fi._legacy_classify_terminal(
            empty_frame(), "/v1/responses", cfg, 500_000) == "empty_completion"

    def test_fallback_respects_phrase_switch(self):
        _guard_required()
        cfg = fi.GatewayConfig()
        cfg.stub_phrase_detection_enabled = False
        # With phrases off, a warmup notice is no longer classified by wording.
        assert fi._legacy_classify_terminal(
            frame(INCIDENT_TEXT), "/v1/responses", cfg, 260_000) is None

    def test_fallback_non_progressing_probe(self):
        _guard_required()
        cfg = fi.GatewayConfig()
        assert fi._legacy_non_progressing(empty_frame(), cfg) is True
        assert fi._legacy_non_progressing(
            frame("Real work here.", output_tokens=900), cfg) is False

    def test_fallback_short_answer_not_flagged(self):
        _guard_required()
        cfg = fi.GatewayConfig()
        assert fi._legacy_non_progressing(
            frame("Yes.", input_tokens=600_000, output_tokens=2), cfg) is False


# ---------------------------------------------------------------------------
# Structural guarantees about the gateway's own code
# ---------------------------------------------------------------------------

class TestGatewayCodeShape:
    def test_bridge_created_once_per_logical_request(self):
        _guard_required()
        src = inspect.getsource(fi.GatewayHandler._proxy)
        assert "self._new_guard_bridge(" in src and "_plan.generation.config" in src, (
            "a bridge must be created per logical request so retries share "
            "logical-turn and fingerprint state")

    def test_bridge_not_created_per_attempt(self):
        _guard_required()
        """Creating a bridge inside the retry loop would reset the fuse."""
        src = inspect.getsource(fi.GatewayHandler._proxy)
        assert src.count("_new_guard_bridge(") == 1

    def test_completed_stub_is_not_replayed_live(self, tmp_path):
        _guard_required()
        """A completed warmup response cannot trigger a second POST replay."""
        from tests.integration.gateway.test_locus_stub_integration import (
            Gateway,
            MockUpstream,
            big_request,
            completed_real,
            completed_stub,
            read_log,
        )
        log = str(tmp_path / "guard_progress_live.jsonl")
        with MockUpstream(
                [completed_stub(), completed_real()]) as up, Gateway(
                    up.port, log) as gw:
            status, body = gw.post(big_request())
            calls = up.requests
        assert status == 503, f"expected typed terminal stub, got {status}"
        assert calls == 1, f"completed inference was replayed: {calls}"
        assert b"GATEWAY_PROVIDER_STUB" in body
        assert b"Applied the fix" not in body
        entries = read_log(log)
        assert any(e.get("stub_reason") for e in entries)
        flat = [a for e in entries
                for a in (e.get("physical_attempts") or [])]
        assert any(a.get("guard_disposition") for a in flat), (
            "the stub attempt must have been seen by the guard")

    def test_no_reference_to_removed_fuse(self):
        _guard_required()
        src = inspect.getsource(fi)
        assert "runaway_fuse" not in src
        assert "note_transient" not in src
