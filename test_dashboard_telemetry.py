"""Focused contracts for the dashboard's bounded telemetry read model."""
import json
import os
import tempfile
import time
import unittest

from gateway.dashboard_data import DashboardData, identity_key
from gateway.dashboard_index import SQLiteTelemetryIndex


def record(logical_id, completed, *, provider="meta", account="acct-a",
           model="same-model", route=None, outcome="success", cache_state="UNKNOWN",
           read=None, write=None, eligible=None, provenance="absent",
           attempts=1):
    physical = []
    for number in range(attempts):
        physical.append({
            "request_id": f"{logical_id}#a{number + 1}",
            "environment": "staging", "served_provider": provider,
            "account": account, "route_id": route or provider, "served_model": model,
            "credential_id": "credential-secret",
            "upstream_status": 200 if outcome == "success" else 502,
            "downstream_status": 200, "upstream_service_ms": 22 + number,
            "first_upstream_byte_latency_ms": 10,
            "first_reasoning_latency_ms": 15,
            "first_answer_or_tool_latency_ms": 25,
            "first_downstream_commit_latency_ms": 27,
            "precommit_hold_ms": 12,
            "gateway_parse_cpu_ms": 1,
            "downstream_write_block_ms": 2,
            "latency_classification": "PRECOMMIT_WITHHELD",
            "cache_read_tokens": read, "raw_cache_read_tokens": read,
            "cache_write_tokens": write, "raw_cache_write_tokens": write,
            "cache_read_provenance": provenance,
            "cache_write_provenance": "reported" if write is not None else "absent",
            "cache_observation_state": cache_state,
            "cache_eligible_input_tokens": eligible,
            "cache_eligible_input_provenance": "reported" if eligible is not None else "absent",
            "cache_accounting_basis": "reported_input_includes_cache_read",
        })
    return {
        "logical_request_id": logical_id, "request_id": logical_id,
        "timestamp_started": completed - 0.1, "timestamp_completed": completed,
        "runtime_generation": 4, "build_commit": "commit-abc", "code_identity": "tree-xyz",
        "model": model, "resolved_model": model, "served_model": model,
        "served_provider": provider, "endpoint_id": route or provider,
        "final_gateway_outcome": outcome,
        "failure_category": "provider_5xx" if outcome != "success" else "",
        "gateway_error_code": "UPSTREAM_FAILURE" if outcome != "success" else "",
        "duration_ms": 25, "admission_wait_ms": 3, "upstream_service_ms": 22,
        "downstream_outcome": "complete", "physical_attempt_count": attempts,
        "physical_attempts": physical,
        "cache_read_tokens": read, "raw_cache_read_tokens": read,
        "cache_read_provenance": provenance,
        "cache_write_tokens": write,
        "cache_write_provenance": "reported" if write is not None else "absent",
        "cache_observation_state": cache_state,
        "cache_eligible_input_tokens": eligible,
        "cache_eligible_input_provenance": "reported" if eligible is not None else "absent",
        "cache_accounting_basis": "reported_input_includes_cache_read",
        "prompt": "MUST NOT BE INDEXED", "response": "MUST NOT BE INDEXED",
        "api_key": "MUST NOT BE INDEXED",
    }


class DashboardTelemetryIndexTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.log = os.path.join(self.tmp.name, "requests.jsonl")
        self.db = os.path.join(self.tmp.name, "state", "index.sqlite")
        self.index = SQLiteTelemetryIndex(self.log, self.db, max_records=2)

    def append(self, item):
        with open(self.log, "ab") as stream:
            stream.write(json.dumps(item).encode() + b"\n")

    def test_latency_classification_requires_measured_dominant_evidence(self):
        from gateway.runtime.http_attempt_record import _latency_classification
        self.assertEqual(_latency_classification(
            upstream_ms=5000, header_ms=10, first_byte_ms=20,
            precommit_ms=4000, parse_cpu_ms=20, write_block_ms=10,
            admission_wait_ms=0, retry_delay_ms=0), "PRECOMMIT_WITHHELD")
        self.assertEqual(_latency_classification(
            upstream_ms=5000, header_ms=10, first_byte_ms=20,
            precommit_ms=0, parse_cpu_ms=4000, write_block_ms=10,
            admission_wait_ms=0, retry_delay_ms=0), "GATEWAY_PARSE_SLOW")
        self.assertEqual(_latency_classification(
            upstream_ms=10, header_ms=1, first_byte_ms=1,
            precommit_ms=None, parse_cpu_ms=0, write_block_ms=0,
            admission_wait_ms=5000, retry_delay_ms=0), "ADMISSION_WAIT")
        self.assertEqual(_latency_classification(
            upstream_ms=5000, header_ms=10, first_byte_ms=20,
            precommit_ms=0, parse_cpu_ms=20, write_block_ms=10,
            admission_wait_ms=100, retry_delay_ms=5000), "RETRY_DELAY")
        self.assertEqual(_latency_classification(
            upstream_ms=50, header_ms=1, first_byte_ms=1,
            precommit_ms=None, parse_cpu_ms=0, write_block_ms=0,
            admission_wait_ms=0, retry_delay_ms=0), "UNKNOWN")

    def test_incremental_restart_and_logical_attempt_deduplication(self):
        self.append(record("req-1", time.time() - 5, attempts=2))
        result = self.index.ingest_once()
        self.assertEqual(result["new_requests"], 1)
        restarted = SQLiteTelemetryIndex(self.log, self.db, max_records=2)
        self.assertEqual(restarted.ingest_once()["new_requests"], 0)
        self.assertEqual(restarted.count_rows(), 1)
        detail = restarted.get_request("req-1")
        self.assertEqual(len(detail["attempts"]), 2)
        serialized = json.dumps(detail)
        for secret in ("MUST NOT BE INDEXED", "credential-secret", "api_key"):
            self.assertNotIn(secret, serialized)
        self.assertEqual(detail["credential_reference"], detail["attempts"][0]["credential_reference"])
        self.assertEqual(detail["attempts"][0]["first_reasoning_latency_ms"], 15)
        self.assertEqual(detail["attempts"][0]["precommit_hold_ms"], 12)
        self.assertEqual(
            detail["attempts"][0]["latency_classification"],
            "PRECOMMIT_WITHHELD")

    def test_partial_line_is_not_indexed_and_reports_partial_history(self):
        with open(self.log, "wb") as stream:
            stream.write(json.dumps(record("req-partial", time.time() - 5)).encode())
        result = self.index.ingest_once()
        self.assertTrue(result["partial_line"])
        self.assertEqual(self.index.count_rows(), 0)
        with open(self.log, "ab") as stream:
            stream.write(b"\n")
        self.assertEqual(self.index.ingest_once()["new_requests"], 1)

    def test_rename_rotation_and_copytruncate_recovery_deduplicate_stable_ids(self):
        self.append(record("before-rotation", time.time() - 5))
        self.index.ingest_once()
        os.replace(self.log, self.log + ".1")
        self.append(record("after-rotation", time.time() - 4))
        self.assertEqual(self.index.ingest_once()["new_requests"], 1)
        with open(self.log, "wb") as stream:
            stream.write((json.dumps({"logical_request_id": "after-rotation",
                                      "timestamp_completed": time.time(),
                                      "final_gateway_outcome": "success"}) + "\n").encode())
        self.assertEqual(self.index.ingest_once()["new_requests"], 0)
        self.append(record("after-truncate", time.time() - 3))
        result = self.index.ingest_once()
        self.assertEqual(result["new_requests"], 1)
        self.assertEqual(self.index.count_rows(), 3)

    def test_malformed_newline_records_increment_completeness_gap(self):
        with open(self.log, "wb") as stream:
            stream.write(b"not-json\n")
            stream.write((json.dumps(record("valid", time.time() - 2)) + "\n").encode())
        self.index.ingest_once()
        completeness = self.index.completeness()
        self.assertEqual(completeness["malformed_records"], 1)
        self.assertTrue(completeness["partial"])
        self.assertEqual(self.index.count_rows(), 1)

    def test_cache_projection_distinguishes_hit_miss_unknown_and_unsupported(self):
        for item in (
            record("hit", time.time() - 4, cache_state="HIT", read=20, write=5, eligible=100, provenance="reported"),
            record("miss", time.time() - 3, cache_state="MISS", read=0, write=0, eligible=100, provenance="reported"),
            record("unknown", time.time() - 2),
            record("unsupported", time.time() - 1, cache_state="UNSUPPORTED"),
        ):
            self.append(item)
        self.index.ingest_once()
        self.index.ingest_once()
        self.index.ingest_once()
        result = DashboardData(self.index).cache(window="24h")
        summary = result["summary"]
        self.assertEqual(summary["read_tokens"], 20)
        self.assertEqual(summary["write_tokens"], 5)
        self.assertEqual(summary["reuse_rate"], 0.1)
        self.assertEqual(summary["coverage"], 2 / 3)
        counts = summary["state_counts"]
        self.assertEqual(counts["HIT"], 1)
        self.assertEqual(counts["MISS"], 1)
        self.assertEqual(counts["UNKNOWN"], 1)
        self.assertEqual(counts["UNSUPPORTED"], 1)
        self.assertNotIn("_denominator_tokens", json.dumps(result))

    def test_request_detail_retains_only_exact_allowlisted_provider_cache_fields(self):
        item = record("raw-cache", time.time() - 1, cache_state="HIT",
                      read=20, eligible=100, provenance="reported")
        item["raw_cache_fields"] = {
            "prompt_tokens_details.cached_tokens": 20,
            "cache_creation_input_tokens": 4,
            "cache_read_reported": True,
            "prompt": "must not be indexed",
        }
        item["physical_attempts"][0]["raw_cache_fields"] = dict(item["raw_cache_fields"])
        self.append(item)
        self.index.ingest_once()
        detail = DashboardData(self.index).request_detail("raw-cache")["request"]
        self.assertEqual(detail["cache"]["raw_provider_fields"], {
            "prompt_tokens_details.cached_tokens": 20,
            "cache_creation_input_tokens": 4,
            "cache_read_reported": True,
        })
        self.assertNotIn("must not be indexed", json.dumps(detail))

    def test_provider_and_model_identity_preserve_same_named_models(self):
        self.append(record("meta", time.time() - 2, provider="meta", account="a", route="meta-primary"))
        self.append(record("or", time.time() - 1, provider="meta", account="a", route="meta-secondary"))
        self.index.ingest_once()
        rows = DashboardData(self.index).providers(window="24h")["providers"]
        same_model = [row for row in rows if row["model"] == "same-model"]
        self.assertEqual(len(same_model), 2)
        self.assertEqual(len({row["model_key"] for row in same_model}), 2)
        self.assertNotEqual(identity_key("staging", "meta", "a", "same-model", "meta-primary"),
                            identity_key("staging", "meta", "a", "same-model", "meta-secondary"))
        first = identity_key("staging", "meta", "a", "same-model", "meta-primary")
        filtered = DashboardData(self.index).requests(window="24h", model=first)
        self.assertEqual(len(filtered["requests"]), 1)

    def test_timeseries_uses_explicit_aligned_buckets_and_limits_are_validated(self):
        self.append(record("series", time.time() - 5, attempts=2))
        self.index.ingest_once()
        result = DashboardData(self.index).timeseries(window="5m")
        self.assertTrue(result["buckets"])
        self.assertIn("timestamp", result["buckets"][0])
        self.assertEqual(result["bucket_seconds"], 15)
        with self.assertRaises(ValueError):
            DashboardData(self.index).requests(window="2d")
        with self.assertRaises(ValueError):
            DashboardData(self.index).requests(limit=101)

    def test_request_cursor_is_window_bound_and_detail_has_attempts(self):
        for n in range(4):
            self.append(record(f"page-{n}", time.time() - 10 + n))
        self.index.ingest_once()
        self.index.ingest_once()
        self.index.ingest_once()
        data = DashboardData(self.index)
        first = data.requests(window="24h", limit=2)
        self.assertIsNotNone(first["next_cursor"])
        second = data.requests(window="24h", limit=2, cursor=first["next_cursor"])
        self.assertEqual(len(second["requests"]), 2)
        self.assertNotEqual(first["requests"][0]["logical_request_id"], second["requests"][0]["logical_request_id"])
        with self.assertRaises(ValueError):
            data.requests(window="1h", cursor=first["next_cursor"])
        detail = data.request_detail("page-0")
        self.assertEqual(detail["request"]["attempts"][0]["attempt_id"], "page-0#a1")


if __name__ == "__main__":
    unittest.main()
