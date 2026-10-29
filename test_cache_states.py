"""Cache-evidence three-state contract: UNKNOWN / MISS / HIT.

HybridInference's Responses surface ships ``cache_read_reported`` so the
gateway can distinguish a provider-reported miss from an unreported
measurement. Before the flag existed, staging MiniMax-M3 traffic (whose
upstream chat usage omits cache fields entirely) scored a fabricated
measured miss on every request, poisoning locality learning and billing.
"""
import json

import pytest

from fi_gateway import _cache_evidence, _provider_usage
from gateway.usage import _cache_ratio


class TestCacheEvidenceStates:
    def test_hi_responses_unknown_flag_false_is_never_a_miss(self):
        ev = _cache_evidence({
            "input_tokens": 100,
            "input_tokens_details": {"cached_tokens": 0},
            "cache_read_reported": False,
        })
        assert ev.authoritative is None
        assert ev.reported is False

    def test_hi_responses_flag_true_beats_field_presence(self):
        # The flag is authoritative: a leaked numeric field next to
        # reported=false must still be UNKNOWN, not a fabricated miss.
        ev = _cache_evidence({
            "input_tokens": 100,
            "input_tokens_details": {"cached_tokens": 0},
            "cached_tokens": 0,
            "cache_read_reported": False,
        })
        assert ev.authoritative is None
        assert ev.reported is False

    def test_hi_responses_miss(self):
        ev = _cache_evidence({
            "input_tokens": 100,
            "input_tokens_details": {"cached_tokens": 0},
            "cache_read_reported": True,
        })
        assert ev.authoritative == 0
        assert ev.reported is True
        assert ev.anomaly == ""

    def test_hi_responses_hit(self):
        ev = _cache_evidence({
            "input_tokens": 100,
            "input_tokens_details": {"cached_tokens": 79},
            "cache_read_reported": True,
        })
        assert ev.authoritative == 79
        assert ev.reported is True

    def test_raw_chat_no_cache_fields_is_unknown(self):
        ev = _cache_evidence({"prompt_tokens": 100, "completion_tokens": 1})
        assert ev.authoritative is None
        assert ev.reported is False

    def test_raw_chat_explicit_zero_is_miss(self):
        ev = _cache_evidence({"prompt_tokens": 100, "cached_tokens": 0})
        assert ev.authoritative == 0
        assert ev.reported is True

    def test_contradictory_fields_publish_nothing_but_flag_measured(self):
        ev = _cache_evidence({"cached_tokens": 5, "prompt_cache_hit_tokens": 9})
        assert ev.authoritative is None
        assert ev.reported is True
        assert ev.anomaly == "cache_fields_disagree"
        assert ev.raw == 5


class TestGatewayConsumesTheResponsesFlag:
    """The gateway must consume cache_read_reported from the actual payload.

    The FI Gateway reads the usage block the upstream returns. The
    HybridInference Responses surface emits cache_read_reported so the
    three states survive; without the gateway honoring that flag, the
    UNKNOWN state would be read as a measured miss.
    """

    @staticmethod
    def _usage_payload(usage: dict) -> dict:
        return json.dumps({"usage": usage}).encode()

    def test_non_streaming_body_consumes_the_flag(self):
        for usage, expected in (
            ({"input_tokens": 100, "input_tokens_details": {"cached_tokens": 0},
              "cache_read_reported": False}, -1),
            ({"input_tokens": 100, "input_tokens_details": {"cached_tokens": 0},
              "cache_read_reported": True}, 0),
            ({"input_tokens": 100, "input_tokens_details": {"cached_tokens": 79},
              "cache_read_reported": True}, 79),
        ):
            metrics = _provider_usage(self._usage_payload(usage), False)
            assert metrics.get("cached_input_tokens", -1) == expected, usage

    def test_streaming_event_consumes_the_flag(self):
        """The SSE path parses the same usage block out of a data frame."""
        def frame(usage: dict) -> bytes:
            return f"data: {json.dumps({'usage': usage})}\n\n".encode()

        for usage, expected in (
            ({"input_tokens": 100, "input_tokens_details": {"cached_tokens": 0},
              "cache_read_reported": False}, -1),
            ({"input_tokens": 100, "input_tokens_details": {"cached_tokens": 0},
              "cache_read_reported": True}, 0),
            ({"input_tokens": 100, "input_tokens_details": {"cached_tokens": 79},
              "cache_read_reported": True}, 79),
        ):
            metrics = _provider_usage(frame(usage), True)
            assert metrics.get("cached_input_tokens", -1) == expected, usage

    def test_cache_ratio_distinguishes_unobservable_from_miss(self):
        """UNKNOWN is unobservable (ratio -1), MISS is a real zero."""
        unknown = _provider_usage(self._usage_payload({
            "input_tokens": 241678, "input_tokens_details": {"cached_tokens": 0},
            "cache_read_reported": False}), False)
        miss = _provider_usage(self._usage_payload({
            "input_tokens": 241678, "input_tokens_details": {"cached_tokens": 0},
            "cache_read_reported": True}), False)
        assert _cache_ratio(unknown.get("cached_input_tokens", -1), 241678) == -1.0
        assert _cache_ratio(miss.get("cached_input_tokens", -1), 241678) == 0.0
