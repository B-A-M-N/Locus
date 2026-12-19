import json
import tempfile
from pathlib import Path
from benchmarks.analyze_telemetry import (
    classify_output_bucket,
    categorize_uncertain_outcome,
    load_telemetry,
    load_telemetry_dataset,
    p50,
    p95,
    TelemetryRecord,
    analyze,
)


def test_classify_output_bucket():
    assert classify_output_bucket(0) == "< 1,500"
    assert classify_output_bucket(100) == "< 1,500"
    assert classify_output_bucket(1499) == "< 1,500"
    assert classify_output_bucket(1500) == "1,500–4,000"
    assert classify_output_bucket(3999) == "1,500–4,000"
    assert classify_output_bucket(4000) == "4,000–8,000"
    assert classify_output_bucket(7999) == "4,000–8,000"
    assert classify_output_bucket(8000) == "8,000–15,000"
    assert classify_output_bucket(14999) == "8,000–15,000"
    assert classify_output_bucket(15000) == "15,000+"
    assert classify_output_bucket(50000) == "15,000+"


def test_p50_and_p95():
    assert p50([]) == 0.0
    assert p95([]) == 0.0
    vals = [10.0, 20.0, 30.0, 40.0, 50.0]
    assert p50(vals) == 30.0
    assert p95(vals) == 50.0


def test_load_telemetry_separates_event_records():
    with tempfile.TemporaryDirectory() as temp:
        log_file = Path(temp) / "mixed-telemetry.jsonl"
        rows = [
            # Event record (has event_type, no timestamp_started)
            {
                "event_type": "admission_queued",
                "request_id": "req-1",
                "attempt": 1,
                "timestamp": "2026-11-03T16:53:34.642900-06:00",
                "queue_depth": 1,
            },
            # Event record (no timestamp_started)
            {
                "request_id": "req-2",
                "event": "heartbeat",
            },
            # Actual request record
            {
                "build_commit": "d33d2ea81d27",
                "timestamp_started": 1794000000.0,
                "model": "minimax-m3.1-flash",
                "http_status": 200,
                "duration_ms": 1000.0,
                "upstream_service_ms": 950.0,
                "admission_wait_ms": 0.5,
                "entered_queue": False,
            },
        ]
        with open(log_file, "w") as f:
            for r in rows:
                f.write(json.dumps(r) + "\n")

        requests, events = load_telemetry_dataset(log_file)
        assert len(requests) == 1
        assert len(events) == 2
        assert requests[0].commit == "d33d2ea8"
        assert requests[0].entered_queue is False

        # load_telemetry should return only requests
        loaded = load_telemetry(log_file)
        assert len(loaded) == 1
        assert loaded[0].commit == "d33d2ea8"


def test_queue_metric_and_timing_behavior():
    # Request 1: Immediate admission, nonzero admission_wait_ms, entered_queue=False
    r1 = TelemetryRecord.from_dict({
        "build_commit": "d33d2ea8",
        "timestamp_started": 1794000000.0,
        "model": "test-model",
        "http_status": 200,
        "duration_ms": 1000.0,
        "upstream_service_ms": 950.0,
        "admission_wait_ms": 0.42,
        "entered_queue": False,
        "queue_wait_ms": 0.0,
        "first_event_latency_ms": 200.0,
        "actual_output_tokens": 100,
    })
    assert r1.entered_queue is False
    assert r1.queue_wait_ms == 0.0
    assert r1.generation_ms == 750.0
    assert r1.generation_tok_per_sec is not None

    # Request 2: Queued request, entered_queue=True
    r2 = TelemetryRecord.from_dict({
        "build_commit": "d33d2ea8",
        "timestamp_started": 1794000010.0,
        "model": "test-model",
        "http_status": 200,
        "duration_ms": 15000.0,
        "upstream_service_ms": 1000.0,
        "admission_wait_ms": 14000.0,
        "entered_queue": True,
        "queue_wait_ms": 13950.0,
        "first_event_latency_ms": 0.0,  # Missing / zero TTFT
        "actual_output_tokens": 100,
    })
    assert r2.entered_queue is True
    assert r2.queue_wait_ms == 13950.0
    # Missing TTFT must return None for generation_ms and generation_tok_per_sec
    assert r2.generation_ms is None
    assert r2.generation_tok_per_sec is None


def test_uncertain_outcome_categorization():
    # Normal TLS failure during response_headers
    r1 = TelemetryRecord.from_dict({
        "build_commit": "83fd4234",
        "timestamp_started": 1794062000.0,
        "http_status": 504,
        "gateway_error_code": "UPSTREAM_OUTCOME_UNCERTAIN",
        "physical_attempts": [{
            "transport_failure_phase": "response_headers",
            "transport_diagnostic": {"phase": "response_headers", "category": "tls"},
        }],
    })
    assert categorize_uncertain_outcome(r1) == "response_headers (tls)"

    # Client disconnected downstream
    r2 = TelemetryRecord.from_dict({
        "build_commit": "83fd4234",
        "timestamp_started": 1794062100.0,
        "http_status": 504,
        "gateway_error_code": "UPSTREAM_OUTCOME_UNCERTAIN",
        "cancellation_cause": "client_disconnected",
        "downstream_outcome": "disconnected",
        "delivery_evidence": "downstream_disconnected_before_upstream_terminal",
        "physical_attempts": [{
            "transport_failure_phase": "unknown",
            "transport_diagnostic": {"phase": "unknown", "category": "unknown"},
        }],
    })
    assert categorize_uncertain_outcome(r2) == "downstream_disconnect (client_disconnected)"


def test_load_telemetry_and_analyze_flow(capsys):
    with tempfile.TemporaryDirectory() as temp:
        log_file = Path(temp) / "test-requests.jsonl"
        records = [
            # Diagnostic event record
            {
                "event_type": "admission_queued",
                "request_id": "diag-1",
                "timestamp": "2026-11-06T12:00:00Z",
            },
            # Release 1 (pre-cutover): short outputs
            {
                "build_commit": "d33d2ea81d27",
                "timestamp_started": 1794000000.0,
                "model": "minimax-m3.1-flash",
                "provider_id": "freeinference",
                "http_status": 200,
                "duration_ms": 4000.0,
                "upstream_service_ms": 3950.0,
                "proxy_entry_to_admission_ms": 40.0,
                "admission_wait_ms": 0.5,
                "entered_queue": False,
                "queue_wait_ms": 0.0,
                "first_event_latency_ms": 2500.0,
                "actual_input_tokens": 150000,
                "actual_output_tokens": 5000,
                "cached_input_tokens": 140000,
                "cache_ratio": 0.93,
                "cache_observation_state": "HIT",
            },
            # Release 2 (post-cutover): long output
            {
                "build_commit": "83fd4234a03c",
                "timestamp_started": 1794061900.0,
                "model": "minimax-m3.1-flash",
                "provider_id": "freeinference",
                "http_status": 200,
                "duration_ms": 25000.0,
                "upstream_service_ms": 24980.0,
                "proxy_entry_to_admission_ms": 15.0,
                "admission_wait_ms": 0.2,
                "entered_queue": False,
                "queue_wait_ms": 0.0,
                "first_event_latency_ms": 2400.0,
                "actual_input_tokens": 120000,
                "actual_output_tokens": 5000,
                "cached_input_tokens": 110000,
                "cache_ratio": 0.92,
                "cache_observation_state": "HIT",
            },
            # Release 2: drain error
            {
                "build_commit": "83fd4234a03c",
                "timestamp_started": 1794061876.0,
                "model": "minimax-m3.1-flash",
                "http_status": 503,
                "gateway_error_code": "GATEWAY_DRAINING",
                "queue_rejection_reason": "gateway_draining",
            },
            # Release 2: uncertain error (downstream disconnect)
            {
                "build_commit": "83fd4234a03c",
                "timestamp_started": 1794062038.0,
                "model": "minimax-m3.1-flash",
                "http_status": 504,
                "gateway_error_code": "UPSTREAM_OUTCOME_UNCERTAIN",
                "cancellation_cause": "client_disconnected",
                "downstream_outcome": "disconnected",
                "delivery_evidence": "downstream_disconnected_before_upstream_terminal",
                "physical_attempts": [{
                    "transport_failure_phase": "unknown",
                    "transport_diagnostic": {"phase": "unknown", "category": "unknown"},
                }],
            },
        ]
        with open(log_file, "w") as f:
            for r in records:
                f.write(json.dumps(r) + "\n")

        loaded = load_telemetry(log_file)
        assert len(loaded) == 4

        # Run analyze
        analyze(log_file, filter_model="minimax-m3.1-flash")
        captured = capsys.readouterr().out
        assert "LOCUS TELEMETRY & CUTOVER PERFORMANCE INVESTIGATION" in captured
        assert "Total Rows Parsed: 5 (Requests: 4, Admission Events: 1)" in captured
        assert "Release Cutover Comparison (d33d2ea8 -> 83fd4234)" in captured
        assert "Release 83fd4234 Drain-Window Events (GATEWAY_DRAINING): 1" in captured
        assert "Release 83fd4234 Uncertain Transport Outcomes: 1" in captured
        assert "downstream_disconnect (client_disconnected)" in captured
