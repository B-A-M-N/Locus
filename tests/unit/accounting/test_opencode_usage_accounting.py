"""Synthetic OpenCode billing facts survive typed accounting persistence."""
from __future__ import annotations

import json
from decimal import Decimal
from types import SimpleNamespace

from gateway.accounting.usage import (
    decode_usage_detail,
    encode_usage_detail,
    observation_from_attempt,
)
from gateway.accounting import AccountingService, PriceTable, SqliteSpendLedger
from gateway.providers.aggregators import OpenCodeGoAdapter
from gateway.providers.base import CanonicalRequest, ProviderResponse
from gateway.providers.opencode import parse_opencode_usage
from gateway.runtime.http_accounting import (
    apply_usage_to_log_entry, usage_provenance_fields,
)
from gateway.providers.response_stream import _merge_stream_usage


def test_go_zero_charge_and_allowance_remain_separate_through_ledger_detail():
    raw_usage = {
        "prompt_tokens": 1200,
        "completion_tokens": 300,
        "cost": 0,
        "opencode": {
            "billing_source": "go",
            "list_cost": 0.00412,
            "allowance": 0.00412,
            "tokens": {
                "input": 1200,
                "output": 300,
                "reasoning": 120,
                "cache_read": 800,
                "cache_write_5m": 2,
                "cache_write_1h": 3,
            },
        },
    }
    response = ProviderResponse(
        status=200,
        headers={"content-type": "application/json"},
        body=json.dumps({"choices": [], "usage": raw_usage}).encode(),
    )
    request = CanonicalRequest(endpoint="chat", model="test-model")
    usage = parse_opencode_usage(response, request=request)

    assert usage.opencode_cost_usd == Decimal("0")
    assert usage.opencode_list_cost_usd == Decimal("0.00412")
    assert usage.opencode_billing_source == "go"
    assert usage.opencode_cost_estimated is None
    assert usage.opencode_allowance_usd == Decimal("0.00412")
    assert usage.cache_read_tokens is not None
    assert usage.cache_read_tokens.value == 800
    assert usage.cache_write_tokens is not None
    assert usage.cache_write_tokens.value == 5

    observation = observation_from_attempt(
        SimpleNamespace(usage=usage,
                        target=SimpleNamespace(provider="opencode_go")),
        provider="opencode_go", account="go-workspace", model="test-model",
        route_id="go", client_identity="caller", credential_id="credential-1",
        credential_version="v1",
    )
    detail = encode_usage_detail(observation)
    assert "prompt" not in detail
    restored = decode_usage_detail(detail)
    assert restored["opencode_cost_usd"] == Decimal("0")
    assert restored["opencode_list_cost_usd"] == Decimal("0.00412")
    assert restored["opencode_billing_source"] == "go"
    assert restored["opencode_allowance_usd"] == Decimal("0.00412")
    assert restored["cache_read_tokens"].value == 800
    assert restored["cache_write_tokens"].value == 5

    ledger = SqliteSpendLedger(in_memory=True)
    service = AccountingService(
        ledger, None, PriceTable("opencode_go", "test", {}))
    entry = service.record_attempt(observation, attempt_id="go-attempt-1")
    assert entry.cost == Decimal("0")
    assert entry.priced is True
    assert entry.price_version == "opencode-console-reported"
    restored_entry = ledger.entries()[0]
    assert restored_entry.observation.opencode_cost_usd == Decimal("0")
    assert restored_entry.observation.opencode_list_cost_usd == Decimal("0.00412")
    assert ledger.sum_spend() == Decimal("0")
    assert ledger.sum_opencode_allowance() == Decimal("0.00412")

    result = SimpleNamespace(usage=usage, target=SimpleNamespace(
        provider="opencode_go"))
    provenance = usage_provenance_fields(result)
    assert provenance["opencode_cost_usd"] == "0"
    assert provenance["opencode_list_cost_usd"] == "0.00412"
    assert provenance["opencode_allowance_usd"] == "0.00412"
    assert provenance["opencode_billing_source"] == "go"
    assert provenance.get("opencode_cost_estimated") is None
    assert "raw" not in provenance
    log_entry = SimpleNamespace()
    apply_usage_to_log_entry(log_entry, result)
    assert log_entry.opencode_cost_usd == "0"
    assert log_entry.opencode_allowance_usd == "0.00412"
    assert log_entry.opencode_billing_source == "go"
    assert log_entry.opencode_cost_estimated is None
    ledger.close()


def test_byok_estimated_cost_is_not_reported_as_charged_cost():
    response = ProviderResponse(
        status=200,
        headers={"content-type": "application/json"},
        body=json.dumps({"choices": [], "usage": {
            "prompt_tokens": 10,
            "completion_tokens": 5,
            "cost": 0.0004,
            "opencode": {
                "billing_source": "byok",
                "list_cost": 0.0004,
                "estimated": True,
            },
        }}).encode(),
    )
    usage = OpenCodeGoAdapter().parse_usage(
        response, request=CanonicalRequest(endpoint="chat", model="m"))
    assert usage.opencode_cost_usd == Decimal("0.0004")
    assert usage.opencode_list_cost_usd == Decimal("0.0004")
    assert usage.opencode_billing_source == "byok"
    assert usage.opencode_cost_estimated is True
    assert usage.opencode_allowance_usd is None
    observation = observation_from_attempt(
        SimpleNamespace(usage=usage, target=SimpleNamespace(provider="opencode_zen")),
        provider="opencode_zen", account="zen-workspace", model="m",
        route_id="zen", client_identity="caller", credential_id="credential-1",
        credential_version="v1",
    )
    ledger = SqliteSpendLedger(in_memory=True)
    service = AccountingService(
        ledger, None, PriceTable("opencode_zen", "test", {}))
    entry = service.record_attempt(observation, attempt_id="zen-attempt-1")
    assert entry.cost is None
    assert entry.priced is False
    assert ledger.entries()[0].observation.opencode_cost_usd == Decimal("0.0004")
    ledger.close()


def test_stream_final_usage_carries_opencode_allowance_and_cache_fields():
    frames = [
        b'data: {"choices":[],"usage":{"prompt_tokens":20,"completion_tokens":7,"cost":0,"opencode":{"billing_source":"go-plus","allowance":0.003,"list_cost":0.003,"tokens":{"cache_read":12,"cache_write_5m":1,"cache_write_1h":2}}}}\n\n',
        b"data: [DONE]\n\n",
    ]
    events = list(OpenCodeGoAdapter().interpret_stream(frames))
    usage_events = [event.usage for event in events if event.usage is not None]
    assert len(usage_events) == 1
    usage = usage_events[0]
    assert usage.opencode_cost_usd == Decimal("0")
    assert usage.opencode_billing_source == "go-plus"
    assert usage.opencode_allowance_usd == Decimal("0.003")
    assert usage.cache_read_tokens.value == 12
    assert usage.cache_write_tokens.value == 3


def test_messages_stream_merges_early_tokens_with_final_billing_event():
    frames = [
        b'event: message_start\ndata: {"type":"message_start","message":{"usage":{"input_tokens":20}}}\n\n',
        b'event: message_delta\ndata: {"type":"message_delta","usage":{"output_tokens":7,"cost":0,"opencode":{"billing_source":"go","allowance":0.002,"list_cost":0.002}}}\n\n',
        b'event: message_stop\ndata: {"type":"message_stop"}\n\n',
    ]
    usage_events = [event.usage for event in OpenCodeGoAdapter().interpret_stream(frames)
                    if event.usage is not None]
    assert len(usage_events) == 2

    # response_stream is the single AttemptResult collector; it must retain
    # the initial input count and the terminal event's billing/output values.
    merged = None
    for usage in usage_events:
        merged = _merge_stream_usage(merged, usage)
    assert merged.input_tokens.value == 20
    assert merged.input_tokens.provenance.value == "reported"
    assert merged.output_tokens.value == 7
    assert merged.opencode_cost_usd == Decimal("0")
    assert merged.opencode_billing_source == "go"
    assert merged.opencode_allowance_usd == Decimal("0.002")


def test_legacy_usage_detail_v1_still_decodes():
    restored = decode_usage_detail(json.dumps({
        "version": 1,
        "tokens": {name: None for name in (
            "input_tokens", "output_tokens", "cached_input_tokens",
            "cache_read_tokens", "cache_write_tokens")},
        "attempt": 1,
        "wasted": False,
    }))
    assert "opencode_cost_usd" not in restored
