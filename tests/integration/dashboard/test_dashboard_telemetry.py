"""Focused contracts for the dashboard's bounded telemetry read model."""
import json
import os
import tempfile
import time
import unittest

from gateway.dashboard_data import DashboardData, identity_key
from gateway.dashboard_index import SQLiteTelemetryIndex
from gateway.dashboard_overview_metrics import DashboardOverviewMetricsData
from gateway.dashboard_timeseries_data import DashboardTimeseriesData


def record(logical_id, completed, *, provider="meta", account="acct-a",
           model="same-model", route=None, outcome="success", cache_state="UNKNOWN",
           read=None, write=None, eligible=None, provenance="absent",
           attempts=1, client="", client_mode="cooperative",
           downstream_outcome="complete"):
    physical = []
    for number in range(attempts):
        physical.append({
            "request_id": f"{logical_id}#a{number + 1}",
            "execution_outcome": "executed",
            "environment": "staging", "served_provider": provider,
            "account": account, "route_id": route or provider, "served_model": model,
            "client_credential_reference": "credential-secret",
            "upstream_credential_mode": "managed",
            "upstream_credential_reference": "a" * 16,
            "upstream_credential_version_reference": "b" * 16,
            "upstream_credential_fingerprint": "c" * 12,
            "resolved_model": model,
            "served_provider": provider,
            "upstream_status": 200 if outcome == "success" else 502,
            "downstream_status": 200, "upstream_service_ms": 22 + number,
            "header_latency_ms": 8,
            "first_upstream_byte_latency_ms": 10,
            "first_reasoning_latency_ms": 15,
            "first_answer_or_tool_latency_ms": 25,
            "reasoning_to_answer_or_tool_ms": 10,
            "first_downstream_commit_latency_ms": 27,
            "semantic_output_to_commit_ms": 2,
            "upstream_body_stream_ms": 30,
            "max_upstream_chunk_gap_ms": 12,
            "output_tokens": 120,
            "output_tokens_provenance": "reported",
            "reported_output_tokens_per_stream_second": 4000,
            "precommit_hold_ms": 12,
            "gateway_parse_cpu_ms": 1,
            "downstream_write_block_ms": 2,
            "transport_connect_setup_ms": 3,
            "transport_request_write_ms": 1,
            "transport_response_headers_wait_ms": 5,
            "transport_connection_reused": False,
            "upstream_wait_poll_mode": "selectable",
            "upstream_wait_poll_count": 7,
            "downstream_disconnect_detected_by_wait_poll": True,
            "downstream_disconnect_probe_failed": False,
            "downstream_disconnect_detected_after_attempt_ms": 50.0,
            "disconnect_to_attempt_result_ms": 2.5,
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
        "actual_input_tokens": 840, "estimated_actual_input_tokens": 900,
        "muse_instance_id": "",
        "proxy_entry_to_first_attempt_start_ms": 7.5,
        "proxy_entry_to_admission_ms": 4.0,
        "admission_return_to_first_attempt_start_ms": 2.0,
        "client": client, "client_identity_mode": client_mode,
        "downstream_outcome": downstream_outcome, "physical_attempt_count": attempts,
        "lifecycle_attempt_count": attempts,
        "physical_attempts": physical,
        "credential_id": "client-auth-id",
        "upstream_credential_mode": "managed",
        "upstream_credential_reference": "a" * 16,
        "upstream_credential_version_reference": "b" * 16,
        "upstream_credential_fingerprint": "c" * 12,
        "served_model": model,
        "served_provider": provider,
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

    def test_client_correlation_and_delivery_evidence_are_bounded_and_untrusted(self):
        from types import SimpleNamespace
        from gateway.observability.logentry import (
            client_correlation_id, delivery_evidence,
        )

        self.assertEqual(client_correlation_id("01ABC-def_2"), "01ABC-def_2")
        self.assertEqual(client_correlation_id("bad value"), "")
        self.assertEqual(client_correlation_id("x" * 97), "")
        self.assertEqual(client_correlation_id("a\r\nb"), "")
        self.assertEqual(delivery_evidence(SimpleNamespace(
            stream_requested=True, terminal_event_present=True,
            downstream_outcome="disconnected", final_gateway_outcome="client_disconnected",
        )), "upstream_terminal_seen_downstream_disconnected")
        self.assertEqual(delivery_evidence(SimpleNamespace(
            stream_requested=True, terminal_event_present=False,
            downstream_outcome="disconnected", final_gateway_outcome="client_disconnected",
        )), "downstream_disconnected_before_upstream_terminal")
        self.assertEqual(delivery_evidence(SimpleNamespace(
            stream_requested=True, terminal_event_present=True,
            downstream_outcome="complete", final_gateway_outcome="success",
        )), "upstream_terminal_and_gateway_write_complete")
        self.assertEqual(delivery_evidence(SimpleNamespace(
            stream_requested=True, terminal_event_present=True,
            downstream_outcome="delivery_failed", final_gateway_outcome="delivery_failed",
        )), "upstream_terminal_seen_delivery_failed")

    def test_caller_attribution_groups_by_client_label_with_splits(self):
        # Locks the "where requests come from" contract: the overview
        # attributes exact-window outcome splits to the calling client
        # label (principal name), so one chatty client cannot read as
        # provider-wide failure.
        from gateway.dashboard_data import DashboardData
        now = time.time()
        self.append(record("ok-1", now - 30, client="muse-code"))
        self.append(record("ok-2", now - 20, client="muse-code"))
        self.append(record("disc-1", now - 10, client="hermes-c",
                           outcome="client_disconnected"))
        while True:
            result = self.index.ingest_once()
            if not result.get("backlog"):
                break
        overview = DashboardData(self.index).overview(window="15m")
        callers = {item["caller_identity"]: item
                   for item in overview["caller_attribution"]["callers"]}
        self.assertEqual(callers["muse-code"]["requests"], 2)
        self.assertEqual(callers["muse-code"]["verified_success"], 2)
        self.assertEqual(callers["muse-code"]["downstream_disconnects"], 0)
        self.assertEqual(callers["hermes-c"]["requests"], 1)
        self.assertEqual(callers["hermes-c"]["downstream_disconnects"], 1)
        self.assertEqual(callers["hermes-c"]["caller_identity_mode"],
                         "cooperative")

    def test_application_key_version_projection_is_validated_and_authenticated(self):
        from gateway.dashboard_record_projection import safe_request_record

        source = {
            "logical_request_id": "key-version-event",
            "timestamp_started": 100.0,
            "timestamp_completed": 101.0,
            "client": "muse",
            "client_identity_mode": "authenticated",
            "client_key_id": "a" * 32,
        }
        row, _attempts = safe_request_record(source)
        self.assertEqual(json.loads(row["payload"])["client_key_id"], "a" * 32)
        self.assertEqual(row["client_key_id"], "a" * 32)

        source["client_identity_mode"] = "cooperative"
        self.assertEqual(
            json.loads(safe_request_record(source)[0]["payload"])["client_key_id"], "")
        source["client_identity_mode"] = "authenticated"
        source["client_key_id"] = "not-an-opaque-key-version"
        self.assertEqual(
            json.loads(safe_request_record(source)[0]["payload"])["client_key_id"], "")

    def test_application_key_last_success_is_per_version_and_conservative(self):
        from gateway.dashboard_client_key_usage import last_successful_use

        now = time.time()
        first_id, second_id = "a" * 32, "b" * 32
        for logical_id, completed, key_id, outcome in (
                ("first-old", now - 20, first_id, "success"),
                ("first-new", now - 5, first_id, "success"),
                ("second-failed", now - 3, second_id, "upstream_error")):
            item = record(logical_id, completed, outcome=outcome,
                          client="shared", client_mode="authenticated")
            item["client_key_id"] = key_id
            self.append(item)
        while self.index.ingest_once()["backlog"]:
            pass
        completeness = self.index.completeness()
        completeness["gateway_source_match"] = True
        keys = [
            {"key_id": first_id, "principal_id": "shared",
             "created_at": now - 30},
            {"key_id": second_id, "principal_id": "shared",
             "created_at": now - 10},
        ]
        usage = last_successful_use(self.index, keys, completeness)
        self.assertEqual(usage[first_id], {
            "state": "observed", "timestamp": now - 5})
        self.assertEqual(usage[second_id], {
            "state": "unknown", "timestamp": None})

        for field, value in (
                ("partial", True), ("backlog", True),
                ("lost_rotated_sources", 1), ("malformed_records", 1),
                ("dropped_records", 1),
                ("verification_state", "unverified"),
                ("verification_failures", [{"reason": "stat_failed"}]),
                ("gateway_source_match", False)):
            with self.subTest(field=field):
                stale = dict(completeness)
                stale[field] = value
                self.assertTrue(all(
                    item["state"] == "unknown"
                    for item in last_successful_use(self.index, keys, stale).values()))

        before_history = dict(completeness, indexed_from=now - 10)
        old_key = [{"key_id": "c" * 32, "created_at": now - 100}]
        self.assertEqual(
            last_successful_use(self.index, old_key, before_history)["c" * 32],
            {"state": "unknown", "timestamp": None})

    def test_application_key_last_success_chunks_parameterized_key_ids(self):
        from gateway.dashboard_client_key_usage import last_successful_use

        class QueryRecorder:
            def __init__(self):
                self.calls = []

            def query(self, sql, params):
                self.calls.append((sql, tuple(params)))
                return []

        fake = QueryRecorder()
        keys = [{"key_id": f"{number:032x}", "created_at": 2}
                for number in range(405)]
        completeness = {
            "available": True, "partial": False, "backlog": False,
            "lost_rotated_sources": 0, "malformed_records": 0,
            "dropped_records": 0, "history_coverage_invalid": False,
            "verification_state": "verified",
            "verification_failures": [], "gateway_source_match": True,
            "indexed_from": 1,
        }
        usage = last_successful_use(fake, keys, completeness)
        self.assertEqual([len(params) for _sql, params in fake.calls], [400, 5])
        for sql, params in fake.calls:
            self.assertIn("client_key_id IN (", sql)
            self.assertNotIn("json_extract", sql)
            self.assertNotIn(params[0], sql)
        self.assertTrue(all(
            item["state"] == "unknown"
            for item in usage.values()))

    def test_probe_sourced_evidence_never_renders_as_inference_up(self):
        # C2: even if a readiness item ever carried probe-sourced
        # evidence, the dashboard must not present it as inference
        # up/down. Probe reachability is metadata evidence only.
        from gateway.dashboard_data import DashboardData
        now = time.time()
        self.append(record("ok-1", now - 30))
        while True:
            result = self.index.ingest_once()
            if not result.get("backlog"):
                break
        readiness = {
            "configured": True,
            "providers": [{
                "provider": "staging",
                "usable": True,
                "verified": True,
                "verification_state": "verified",
                "evidence_source": "active_probe",
                "reason": "Metadata endpoint reachable.",
            }],
        }
        rows = DashboardData(self.index).providers(readiness=readiness)["providers"]
        self.assertTrue(rows)
        self.assertEqual(rows[0]["availability"]["state"], "request_ok")

    def test_overview_projects_effective_security_profile(self):
        from gateway.dashboard_data import DashboardData
        overview = DashboardData(self.index).overview(
            gateway_status={"security": {
                "profile": "hardened",
                "client_identity_mode": "authenticated",
                "legacy_credential_passthrough": False,
            }})
        self.assertEqual(overview["runtime"]["security_profile"], "hardened")
        self.assertEqual(overview["runtime"]["client_identity_mode"], "authenticated")
        self.assertIs(
            overview["runtime"]["legacy_credential_passthrough"], False)

    def test_muse_activity_groups_asserted_ids_without_claiming_live_state(self):
        now = time.time()
        first = record("muse-a", now - 1, read=500)
        first.update({
            "muse_instance_id": "instance-1",
            "muse_session_id": "session-1",
            "muse_thread_id": "thread-1",
            "muse_turn_id": "turn-1",
            "muse_request_kind": "continuation",
            "actual_input_tokens": 700,
            "estimated_actual_input_tokens": 800,
            "downstream_outcome": "disconnected",
            "terminal_event_present": True,
            "delivery_evidence": (
                "upstream_terminal_seen_downstream_disconnected"),
        })
        second = record("muse-b", now - 2, read=200)
        second.update({
            "muse_instance_id": "instance-1",
            "muse_session_id": "session-1",
            "muse_thread_id": "thread-1",
            "muse_turn_id": "turn-2",
            "muse_request_kind": "tool_recovery",
            "actual_input_tokens": -1,
            "estimated_actual_input_tokens": 950,
        })
        self.append(first)
        self.append(second)

        result = DashboardData(self.index).muse_activity(window="24h")
        self.assertEqual(len(result["activity"]), 1)
        item = result["activity"][0]
        self.assertEqual(item["instance_id"], "instance-1")
        self.assertEqual(item["session_id"], "session-1")
        self.assertEqual(item["request_count"], 2)
        self.assertEqual(item["reported_input_tokens"], 700)
        self.assertEqual(item["reported_input_token_requests"], 1)
        self.assertEqual(item["estimated_input_tokens"], 1750)
        self.assertEqual(item["correlation_trust"], "client_asserted")
        self.assertEqual(item["active_state"], "unknown")
        self.assertEqual(
            item["last_delivery_evidence"],
            "upstream_terminal_seen_downstream_disconnected")

    def test_token_investigation_attributes_growth_repeats_and_peak_request(self):
        now = time.time()
        for offset, logical_id, tokens in (
                (2, "token-small", 3_100), (1, "token-large", 186_800)):
            item = record(logical_id, now - offset, read=2_800, attempts=2)
            item.update({
                "muse_instance_id": "instance-a",
                "muse_session_id": "session-a",
                "client": "research-worker",
                "client_identity_mode": "authenticated",
                "credential_id": "client-key-ref",
                "request_fingerprint": "f" * 64,
                "actual_input_tokens": tokens,
                "estimated_actual_input_tokens": tokens + 10,
                "output_tokens": 80,
                "physical_attempt_count": 2,
                "body_finished": True,
                "terminal_event_present": True,
                "cache_read_tokens": 2_800,
                "cache_read_provenance": "reported",
                "cache_eligible_input_tokens": tokens,
                "cache_eligible_input_provenance": "reported",
                "input_policy_state": "exceeded_observed" if tokens > 128_000 else "within_limit",
                "request_cost_warning": tokens > 128_000,
            })
            for attempt in item["physical_attempts"]:
                attempt["output_tokens"] = 80
                attempt["output_tokens_provenance"] = "reported"
            self.append(item)
        while self.index.ingest_once()["backlog"]:
            pass

        data = DashboardData(self.index)
        investigation = data.muse_activity(window="24h")["activity"][0]
        self.assertEqual(investigation["observed_input_min"], 3_100)
        self.assertEqual(investigation["observed_input_max"], 186_800)
        self.assertEqual(investigation["consecutive_growth_events"], 1)
        self.assertEqual(investigation["repeated_fingerprint_requests"], 1)
        self.assertEqual(investigation["input_limit_exceedances"], 1)
        self.assertEqual(investigation["request_cost_warnings"], 1)
        self.assertEqual(investigation["max_input_cache_reuse"], 0.015)
        self.assertTrue(investigation["large_input_small_output_signal"])
        self.assertEqual(investigation["max_input_request_id"], "token-large")

        summary = data.requests(window="24h")["requests"][0]
        self.assertEqual(summary["caller_identity"], "research-worker")
        self.assertEqual(summary["input_tokens"], 186_800)
        self.assertEqual(summary["cached_input_tokens"], 2_800)
        self.assertEqual(summary["request_fingerprint"], "f" * 64)
        detail = data.request_detail("token-large")["request"]
        self.assertEqual(detail["caller_identity_mode"], "authenticated")
        self.assertEqual(detail["context_capacity"], "unknown")

    def test_source_ip_projection_is_validated_filterable_and_not_a_host_identity(self):
        # The dashboard's window covers [start, now]: records whose
        # `timestamp_completed` is in the future are deliberately excluded
        # (see _window/_where in dashboard_data.py). Build in-window records
        # by backdating so this test exercises the source-IP projection, not
        # the (separately-pinned) future-dated exclusion boundary.
        direct = record("ip-direct", time.time(), client="caller-a",
                        client_mode="authenticated")
        direct.update({
            "peer_address": "100.78.4.9", "peer_port": 45123,
            "source_ip": "100.78.4.9", "source_ip_evidence": "direct_peer",
            "client_machine_label": "spoofed-hostname",
        })
        self.append(direct)
        nat_peer = record("ip-nat-second-caller", time.time() - 0.05,
                          client="caller-b", client_mode="authenticated")
        nat_peer.update({
            "peer_address": "100.78.4.9", "peer_port": 45124,
            "source_ip": "100.78.4.9", "source_ip_evidence": "direct_peer",
        })
        self.append(nat_peer)
        invalid = record("ip-invalid", time.time() - 0.1, client="caller-b")
        invalid.update({
            "peer_address": "127.0.0.1", "peer_port": 45124,
            "source_ip": "203.0.113.8", "source_ip_evidence": "direct_peer",
        })
        self.append(invalid)
        while self.index.ingest_once()["backlog"]:
            pass

        data = DashboardData(self.index)
        page = data.requests(window="24h", source_ip="100.78.4.9", caller="caller-a")
        self.assertEqual([item["request_id"] for item in page["requests"]], ["ip-direct"])
        same_nat = data.requests(window="24h", source_ip="100.78.4.9")
        self.assertEqual(len(same_nat["requests"]), 2)
        self.assertEqual(
            {item["caller_identity"] for item in same_nat["requests"]},
            {"caller-a", "caller-b"},
        )
        source_groups = data.overview(window="24h")["source_ip_attribution"]["sources"]
        nat_group = next(item for item in source_groups
                         if item["source_ip"] == "100.78.4.9")
        self.assertEqual(nat_group["requests"], 2)
        self.assertEqual(nat_group["caller_identities"], 2)
        self.assertEqual(nat_group["authenticated_callers"], 2)
        self.assertEqual(nat_group["physical_attempts"], 2)
        detail = data.request_detail("ip-direct")["request"]
        self.assertEqual(detail["source_ip_evidence"], "direct_peer")
        self.assertEqual(detail["client_machine_label"], "")
        invalid_detail = data.request_detail("ip-invalid")["request"]
        self.assertEqual(invalid_detail["source_ip"], "")
        self.assertEqual(invalid_detail["source_ip_evidence"], "unknown")
        with self.assertRaises(ValueError):
            data.requests(window="24h", source_ip="not-an-ip")

    def test_first_attempt_records_proxy_entry_setup_once(self):
        from types import SimpleNamespace

        from gateway.runtime.http_observability import HTTPAttemptObserver

        handler = SimpleNamespace(
            _proxy_entry_monotonic=time.monotonic() - 0.02)
        log_entry = SimpleNamespace(
            proxy_entry_to_first_attempt_start_ms=None)
        state = {"proxy_entry_to_first_attempt_start_ms": None}
        observer = HTTPAttemptObserver(
            handler=handler, environment="test", views=None, state=state,
            request_id="request", route_model="model", log_entry=log_entry,
            client="client", observe=lambda *_args, **_kwargs: None)

        observer.attempt_start()
        first = log_entry.proxy_entry_to_first_attempt_start_ms
        self.assertGreaterEqual(first, 10.0)
        handler._proxy_entry_monotonic = time.monotonic() - 1
        observer.attempt_start()
        self.assertEqual(
            log_entry.proxy_entry_to_first_attempt_start_ms, first)

    def test_latency_classification_requires_measured_dominant_evidence(self):
        from gateway.runtime.http_attempt_record import _latency_classification
        common = dict(
            precommit_ms=0, parse_cpu_ms=0, write_block_ms=0,
            admission_wait_ms=0, retry_delay_ms=0,
        )
        self.assertEqual(_latency_classification(
            upstream_ms=22000, header_ms=1200, first_byte_ms=1300,
            first_output_ms=5000, connect_setup_ms=100,
            request_write_ms=100, response_headers_wait_ms=1000,
            **common), "UPSTREAM_BODY_STREAM")
        self.assertEqual(_latency_classification(
            upstream_ms=22000, header_ms=12200, first_byte_ms=12300,
            first_output_ms=15300, connect_setup_ms=100,
            request_write_ms=100, response_headers_wait_ms=12000,
            **common), "UPSTREAM_HEADERS")
        self.assertEqual(_latency_classification(
            upstream_ms=22000, header_ms=1200, first_byte_ms=1300,
            first_output_ms=15000, connect_setup_ms=100,
            request_write_ms=100, response_headers_wait_ms=1000,
            **common), "UPSTREAM_GENERATION")
        self.assertEqual(_latency_classification(
            upstream_ms=22000, header_ms=1200, first_byte_ms=1300,
            first_output_ms=15000, connect_setup_ms=100,
            request_write_ms=100, response_headers_wait_ms=1000,
            **{**common, "parse_cpu_ms": 1200, "write_block_ms": 8000,
               "precommit_ms": 11000}), "UPSTREAM_GENERATION")
        self.assertEqual(_latency_classification(
            upstream_ms=22000, header_ms=1200, first_byte_ms=1300,
            first_output_ms=15000, connect_setup_ms=None,
            request_write_ms=100, response_headers_wait_ms=1000,
            **common), "UNKNOWN")
        self.assertEqual(_latency_classification(
            upstream_ms=22000, header_ms=900, first_byte_ms=1300,
            first_output_ms=15000, connect_setup_ms=100,
            request_write_ms=100, response_headers_wait_ms=1000,
            **common), "UNKNOWN")

    def test_output_stream_rate_requires_reported_usage_and_duration(self):
        from gateway.runtime.http_attempt_record import (
            _reported_output_stream_rate,
        )

        self.assertEqual(_reported_output_stream_rate({
            "output_tokens": 120,
            "output_tokens_provenance": "reported",
        }, 6000), 20.0)
        self.assertIsNone(_reported_output_stream_rate({
            "output_tokens": 120,
            "output_tokens_provenance": "estimated",
        }, 6000))
        self.assertIsNone(_reported_output_stream_rate({
            "output_tokens": 120,
            "output_tokens_provenance": "reported",
        }, 0))

    def test_phase_delta_is_absent_when_commit_precedes_semantic_output(self):
        from gateway.runtime.http_attempt_record import _elapsed_ms_between

        self.assertEqual(_elapsed_ms_between(10, 15), 5)
        self.assertIsNone(_elapsed_ms_between(15, 10))
        self.assertIsNone(_elapsed_ms_between(None, 10))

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
        self.assertEqual(
            detail["client_credential_reference"],
            detail["attempts"][0]["client_credential_reference"])
        self.assertEqual(detail["upstream_credential_reference"], "a" * 16)
        self.assertEqual(
            detail["attempts"][0]["upstream_credential_reference"], "a" * 16)
        self.assertEqual(
            detail["attempts"][0]["upstream_credential_fingerprint"],
            "c" * 12)
        self.assertNotEqual(
            detail["client_credential_reference"],
            detail["upstream_credential_reference"])
        self.assertEqual(detail["attempts"][0]["first_reasoning_latency_ms"], 15)
        self.assertEqual(
            detail["attempts"][0]["reasoning_to_answer_or_tool_ms"], 10)
        self.assertEqual(
            detail["attempts"][0]["semantic_output_to_commit_ms"], 2)
        self.assertEqual(
            detail["attempts"][0]["upstream_body_stream_ms"], 30)
        self.assertEqual(
            detail["attempts"][0]["max_upstream_chunk_gap_ms"], 12)
        self.assertEqual(detail["attempts"][0]["output_tokens"], 120)
        self.assertEqual(
            detail["attempts"][0]["output_tokens_provenance"], "reported")
        self.assertEqual(
            detail["attempts"][0]["reported_output_tokens_per_stream_second"],
            4000)
        self.assertEqual(detail["attempts"][0]["header_latency_ms"], 8)
        self.assertEqual(detail["attempts"][0]["precommit_hold_ms"], 12)
        self.assertEqual(
            detail["attempts"][0]["transport_connect_setup_ms"], 3)
        self.assertFalse(
            detail["attempts"][0]["transport_connection_reused"])
        self.assertEqual(
            detail["attempts"][0]["upstream_wait_poll_mode"], "selectable")
        self.assertEqual(
            detail["attempts"][0]["upstream_wait_poll_count"], 7)
        self.assertTrue(detail["attempts"][0][
            "downstream_disconnect_detected_by_wait_poll"])
        self.assertEqual(
            detail["attempts"][0]["disconnect_to_attempt_result_ms"], 2.5)
        self.assertEqual(detail["transport_connect_setup_ms"], 3)
        self.assertEqual(
            detail["proxy_entry_to_first_attempt_start_ms"], 7.5)
        self.assertEqual(detail["proxy_entry_to_admission_ms"], 4.0)
        self.assertEqual(
            detail["admission_return_to_first_attempt_start_ms"], 2.0)
        self.assertFalse(detail["transport_connection_reused"])
        self.assertEqual(detail["latency_classification"], "PRECOMMIT_WITHHELD")
        self.assertEqual(
            detail["attempts"][0]["latency_classification"],
            "PRECOMMIT_WITHHELD")

    def test_request_latency_projection_uses_slowest_physical_attempt(self):
        item = record("slow-attempt", time.time(), attempts=2)
        item["physical_attempts"][0].update({
            "upstream_service_ms": 12000,
            "header_latency_ms": 8000,
            "first_upstream_byte_latency_ms": 8100,
            "latency_classification": "UPSTREAM_HEADERS",
            "transport_failure_phase": "response_headers",
        })
        item["physical_attempts"][1].update({
            "upstream_service_ms": 250,
            "header_latency_ms": 30,
            "first_upstream_byte_latency_ms": 40,
            "latency_classification": "UNKNOWN",
        })
        self.append(item)
        self.index.ingest_once()
        projection = DashboardData(self.index).requests(window="24h")
        request = projection["requests"][0]
        self.assertEqual(request["latency_classification"], "UPSTREAM_HEADERS")
        self.assertNotIn("dominant_latency_attempt", request)
        detail = DashboardData(self.index).request_detail("slow-attempt")["request"]
        self.assertEqual(detail["dominant_latency_attempt"], 1)
        self.assertEqual(detail["latency_classification"], "UPSTREAM_HEADERS")
        self.assertEqual(detail["transport_failure_phase"], "response_headers")

    def test_partial_line_is_not_indexed_and_reports_partial_history(self):
        with open(self.log, "wb") as stream:
            stream.write(json.dumps(record("req-partial", time.time() - 5)).encode())
        result = self.index.ingest_once()
        self.assertTrue(result["partial_line"])
        self.assertEqual(self.index.count_rows(), 0)
        partial = self.index.completeness()["recent_ingestion_issues"][0]
        self.assertEqual(partial["reason"], "incomplete_line")
        self.assertFalse(partial["time_range_known"])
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
        self.assertTrue(self.index.completeness()["history_coverage_invalid"])

    def test_existing_unmarked_history_cannot_claim_complete_coverage(self):
        import sqlite3

        self.append(record("legacy-index", time.time() - 5))
        self.index.ingest_once()
        connection = sqlite3.connect(self.db)
        try:
            connection.execute(
                "DELETE FROM index_meta WHERE key='history_coverage_invalid'")
            connection.commit()
        finally:
            connection.close()

        upgraded = SQLiteTelemetryIndex(self.log, self.db)
        completeness = upgraded.completeness()
        self.assertTrue(completeness["history_coverage_invalid"])
        self.assertTrue(completeness["partial"])
        connection = sqlite3.connect(self.db)
        try:
            connection.execute(
                "UPDATE index_meta SET value='unexpected' "
                "WHERE key='history_coverage_invalid'")
            connection.commit()
        finally:
            connection.close()
        self.assertTrue(upgraded.completeness()["history_coverage_invalid"])
        connection = sqlite3.connect(self.db)
        try:
            connection.execute(
                "DELETE FROM index_meta WHERE key='history_coverage_invalid'")
            connection.commit()
        finally:
            connection.close()
        self.assertTrue(upgraded.completeness()["history_coverage_invalid"])

    def test_malformed_newline_records_increment_completeness_gap(self):
        with open(self.log, "wb") as stream:
            stream.write(b"not-json\n")
            stream.write((json.dumps(record("valid", time.time() - 2)) + "\n").encode())
        self.index.ingest_once()
        completeness = self.index.completeness()
        self.assertEqual(completeness["malformed_records"], 1)
        self.assertTrue(completeness["partial"])
        self.assertEqual(completeness["ingestion_issue_counts"], {"invalid_json": 1})
        self.assertEqual(completeness["recent_ingestion_issues"][0]["reason"], "invalid_json")
        self.assertFalse(completeness["recent_ingestion_issues"][0]["time_range_known"])
        self.assertEqual(self.index.count_rows(), 1)

    def test_stale_index_reads_not_current_until_caught_up(self):
        # A log that grew after the last ingest batch must read as backlog
        # with explicit source identity and bytes-behind, and the live
        # snapshot must not report telemetry_current until it drains.
        self.append(record("first", time.time() - 5))
        self.index.ingest_once()
        self.assertFalse(self.index.completeness()["backlog"])
        # Log grows after the batch was ingested.
        self.append(record("second", time.time() - 4))
        stale = self.index.completeness()
        self.assertTrue(stale["backlog"])
        self.assertGreater(stale["bytes_behind"], 0)
        self.assertEqual(stale["source_identity"], "requests.jsonl")
        self.assertTrue(stale["live_sources"])
        self.assertGreater(stale["live_sources"][0]["bytes_behind"], 0)
        # Telemetry is current only when the settled index has caught
        # up and is verified, and is not reading an explicitly
        # mismatched gateway log. DashboardTelemetrySource
        # owns that verification and sets
        # index.gateway_source_match; DashboardData must not
        # reimplement it. Production shape is request_log_source
        # = {"configured": True, "path": <abs path>}.
        gateway_status = {"request_log_source": {
            "configured": True, "path": str(self.log)}}
        # Unknown (None) verification does not block current: it is
        # reported for older gateways and for a disconnected gateway, and
        # a gateway disconnect must keep readable local telemetry
        # separate from gateway connectivity. Only an explicit
        # mismatch (False) blocks current.
        self.index.gateway_source_match = None
        snap = DashboardData(self.index).live_snapshot(
            gateway_status=gateway_status, status_connected=False)
        self.assertTrue(snap["telemetry_current"], snap["telemetry"])


        self.assertFalse(self.index.completeness()["backlog"])
        # Explicit mismatch (False) is never current.
        self.index.gateway_source_match = False
        snap = DashboardData(self.index).live_snapshot(
            gateway_status=gateway_status, status_connected=True)
        self.assertFalse(snap["telemetry_current"], snap["telemetry"])
        # Verified (True) plus caught-up backlog is current.
        self.index.gateway_source_match = True
        snap = DashboardData(self.index).live_snapshot(
            gateway_status=gateway_status, status_connected=True)
        self.assertTrue(snap["telemetry_current"], snap["telemetry"])

    def test_fully_consumed_missing_sources_do_not_invalidate_current(self):
        # Active caught-up source plus two missing, fully consumed
        # historical rotated sources: the historical rows must be
        # retained as informational warnings, not verification
        # failures, and telemetry must read current.
        self.append(record("active", time.time() - 5))
        self.index.ingest_once()
        self.assertFalse(self.index.completeness()["backlog"])
        conn = self.index._connect()
        try:
            for index, name in enumerate(("requests.jsonl.1", "requests.jsonl.2")):
                conn.execute(
                    "INSERT INTO source_files(device,inode,path,offset,"
                    "last_size,last_ingested,last_seen,missing) "
                    "VALUES(?,?,?,?,?,?,?,1)",
                    (9000 + index, 9000 + index,
                     os.path.join(self.tmp.name, name), 128, 128,
                     time.time() - 60, time.time() - 60))
            conn.commit()
        finally:
            conn.close()
        completeness = self.index.completeness()
        self.assertEqual(completeness["verification_state"], "verified")
        self.assertEqual(completeness["verification_failures"], [])
        self.assertEqual(completeness["lost_rotated_sources"], 0)
        self.assertEqual(
            sorted(item["source_identity"]
                   for item in completeness["consumed_missing_sources"]),
            ["requests.jsonl.1", "requests.jsonl.2"])
        self.assertTrue(all(
            item["reason"] == "fully_consumed_missing"
            for item in completeness["consumed_missing_sources"]))
        self.index.gateway_source_match = True
        snap = DashboardData(self.index).live_snapshot(
            gateway_status={"request_log_source": {
                "configured": True, "path": str(self.log)}},
            status_connected=True)
        self.assertTrue(snap["telemetry_current"], snap["telemetry"])
        # A missing source with unindexed bytes (lost) is retained as
        # a failure and blocks verified/current.
        conn = self.index._connect()
        try:
            conn.execute(
                "UPDATE source_files SET offset=0, last_size=99 "
                "WHERE path LIKE '%.1'")
            conn.commit()
        finally:
            conn.close()
        lost = self.index.completeness()
        self.assertEqual(lost["lost_rotated_sources"], 1)
        self.assertEqual(lost["verification_state"], "unverified")
        self.assertTrue(any(
            item["reason"] == "source_missing"
            for item in lost["verification_failures"]))

    def test_ingestion_integrity_classifies_schema_and_oversized_records(self):
        self.index.max_line_bytes = 128
        bad_schema = {"timestamp_completed": time.time(), "final_gateway_outcome": "success"}
        with open(self.log, "wb") as stream:
            stream.write((json.dumps(bad_schema) + "\n").encode())
            stream.write(b"x" * 129 + b"\n")
        self.index.ingest_once()
        completeness = self.index.completeness()
        self.assertEqual(completeness["ingestion_issue_counts"], {
            "invalid_schema": 1, "oversized_record": 1})
        self.assertEqual(completeness["historical_integrity_issues"], 2)
        schema_issue = next(item for item in completeness["recent_ingestion_issues"]
                            if item["reason"] == "invalid_schema")
        self.assertTrue(schema_issue["time_range_known"])
        oversized_issue = next(item for item in completeness["recent_ingestion_issues"]
                               if item["reason"] == "oversized_record")
        self.assertFalse(oversized_issue["time_range_known"])

    def test_admission_events_are_counted_not_malformed(self):
        # Regression for F-02: operational queue events share the JSONL
        # stream but are not finalized requests. They must be recognized
        # by event type and counted separately, never validated against
        # the finalized-request schema.
        now = time.time()
        self.append(record("req-ok", now - 30))
        for event_type, attempt in (("admission_queued", 1),
                                    ("retry_admission_queued", 2)):
            self.append({
                "event_type": event_type,
                "request_id": "req-ok", "logical_request_id": "req-ok",
                "attempt": attempt,
                "timestamp": "2026-01-01T00:00:00+00:00",
                "client": "operator",
            })
        with open(self.log, "ab") as stream:
            stream.write(b"not-json\n")
            stream.write((json.dumps({"logical_request_id": "req-bad"}) + "\n").encode())
        total = {"new_requests": 0, "new_events": 0, "malformed_records": 0}
        while True:
            result = self.index.ingest_once()
            for key in total:
                total[key] += result.get(key, 0)
            if not result.get("backlog"):
                break
        # One finalized request, two recognized operational events, one
        # malformed JSON line, one schema-invalid finalized record. The
        # admission events contribute to neither malformed counter.
        self.assertEqual(total["new_requests"], 1)
        self.assertEqual(total["new_events"], 2)
        self.assertEqual(total["malformed_records"], 2)
        counts = self.index.completeness()["ingestion_issue_counts"]
        self.assertEqual(counts.get("invalid_json"), 1)
        self.assertEqual(counts.get("invalid_schema"), 1)
        self.assertNotIn("admission", " ".join(
            item["reason"] for item in
            self.index.completeness()["recent_ingestion_issues"]))
        self.assertEqual(self.index.count_rows(), 1)

    def test_legacy_admission_event_shape_is_counted_not_malformed(self):
        # Compat: a gateway build that predates the explicit event_type
        # key still wrote admission-queue events with the same queue
        # bookkeeping and a stable identifier. Those lines are operational
        # events, not finalized requests. Classifying them by shape keeps
        # the malformed counter honest instead of letting it grow for
        # every event an older build wrote.
        now = time.time()
        self.append(record("req-ok", now - 30))
        self.append({
            "request_id": "req-ok", "logical_request_id": "req-ok",
            "attempt": 1,
            "timestamp": "2026-01-01T00:00:00+00:00",
            "client": "operator",
            "queue_depth": 3,
            "queue_wait_budget_seconds": 30,
            "active_upstream_count": 2,
        })
        total = {"new_requests": 0, "new_events": 0, "malformed_records": 0}
        while True:
            result = self.index.ingest_once()
            for key in total:
                total[key] += result.get(key, 0)
            if not result.get("backlog"):
                break
        self.assertEqual(total["new_requests"], 1)
        self.assertEqual(total["new_events"], 1)
        self.assertEqual(total["malformed_records"], 0)
        counts = self.index.completeness()["ingestion_issue_counts"]
        self.assertEqual(counts.get("invalid_schema", 0), 0)
        self.assertEqual(self.index.count_rows(), 1)

    def test_classifier_version_change_re_reads_source_and_recounts(self):
        # Compat: the per-source counters describe how the classifier that
        # read those bytes understood them. When the classifier changes,
        # the index re-reads the source under the new rules so the
        # reported counts match the current classifier. Historical request
        # rows are keyed by primary key, so re-reading must neither
        # duplicate nor delete them.
        now = time.time()
        self.append(record("req-keep", now - 40))
        self.append({
            "request_id": "req-keep", "logical_request_id": "req-keep",
            "attempt": 1,
            "timestamp": "2026-01-01T00:00:00+00:00",
            "client": "operator",
            "queue_depth": 3,
            "queue_wait_budget_seconds": 30,
        })
        while True:
            result = self.index.ingest_once()
            if not result.get("backlog"):
                break
        self.assertEqual(self.index.count_rows(), 1)
        # Simulate an index whose counters were accumulated by a retired
        # classifier that counted the legacy event shape as malformed.
        conn = self.index._connect()
        try:
            conn.execute(
                "UPDATE source_files SET malformed=1, invalid_schema=1")
            conn.execute(
                "INSERT OR REPLACE INTO index_meta(key,value) "
                "VALUES('record_classifier_version','1')")
            conn.commit()
        finally:
            conn.close()
        self.assertEqual(
            self.index.completeness()["ingestion_issue_counts"].get(
                "invalid_schema"), 1)
        # A new index instance opens the same database and reconciles.
        reopened = SQLiteTelemetryIndex(self.log, self.db)
        total = {"new_requests": 0, "new_events": 0, "malformed_records": 0}
        while True:
            result = reopened.ingest_once()
            for key in total:
                total[key] += result.get(key, 0)
            if not result.get("backlog"):
                break
        conn = reopened._connect()
        try:
            stored = conn.execute(
                "SELECT value FROM index_meta "
                "WHERE key='record_classifier_version'").fetchone()
            self.assertIsNotNone(stored)
            conn.commit()
        finally:
            conn.close()
        completeness = reopened.completeness()
        self.assertEqual(
            completeness["ingestion_issue_counts"].get("invalid_schema", 0), 0)
        self.assertEqual(completeness["malformed_records"], 0)
        self.assertGreaterEqual(completeness["operational_events"], 1)
        # The historical request row survives the re-read exactly once.
        self.assertEqual(reopened.count_rows(), 1)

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
        self.assertEqual(rows[0]["availability"], {
            "configured": False, "usable": None, "verified": None,
            "state": "not monitored", "verification_state": "unverified",
            "evidence_source": "none", "last_observed_at": None,
            "reason": "Independent provider monitoring is disabled.",
        })
        same_model = [row for row in rows if row["model"] == "same-model"]
        self.assertEqual(len(same_model), 2)
        self.assertTrue(all(row["credential_fingerprint"] == "c" * 12
                            for row in same_model))
        self.assertEqual(len({row["model_key"] for row in same_model}), 2)
        self.assertNotEqual(identity_key("staging", "meta", "a", "same-model", "meta-primary"),
                            identity_key("staging", "meta", "a", "same-model", "meta-secondary"))
        first = identity_key("staging", "meta", "a", "same-model", "meta-primary")
        filtered = DashboardData(self.index).requests(window="24h", model=first)
        self.assertEqual(len(filtered["requests"]), 1)

    def test_idle_nvidia_nim_route_remains_visible_without_inventing_a_model(self):
        result = DashboardData(self.index).providers(
            gateway_status={
                "route_environments": ["nvidia-nim"],
                "environments": {"nvidia-nim": {
                    "provider_ids": ["nvidia_nim"],
                    "endpoint_id": "nvidia-nim",
                    "model_capacity": {},
                }},
            })
        row = next(item for item in result["providers"]
                   if item["environment"] == "nvidia-nim")
        self.assertEqual(row["provider"], "nvidia_nim")
        self.assertEqual(row["model"], "")
        self.assertEqual(row["requests"], 0)
        self.assertEqual(row["availability"]["state"], "not monitored")

    def test_provider_availability_notice_distinguishes_monitoring_from_outcomes(self):
        result = DashboardData(self.index).providers(window="24h")
        self.assertFalse(result["coverage"]["availability_configured"])
        self.assertIn("health monitoring is not configured", result["coverage"]["message"])
        self.assertIn("request outcomes remain separately available", result["coverage"]["message"])

    def test_metadata_probe_is_projected_separately_from_request_readiness(self):
        self.append(record("metadata-probe", time.time() - 1, provider="meta"))
        self.index.ingest_once()
        readiness = {
            "status": "degraded", "configured": True,
            "providers": [{
                "provider": "staging", "usable": True, "verified": False,
                "verification_state": "unverified",
                "evidence_source": "configuration",
                "reason": "No inference outcome observed.",
                "availability_probe": {
                    "configured": True, "status": "reachable",
                    "source": "provider_metadata_api", "status_code": 200,
                    "last_observed_at": time.time(),
                    "stale": True, "freshness_state": "stale",
                    "reason": "Metadata API responded; inference not tested.",
                },
            }],
        }
        result = DashboardData(self.index).providers(
            window="24h", readiness=readiness)
        availability = result["providers"][0]["availability"]
        self.assertFalse(availability["verified"])
        self.assertEqual(availability["state"], "unverified")
        self.assertEqual(availability["probe"]["status"], "reachable")
        self.assertEqual(availability["probe"]["source"], "provider_metadata_api")
        self.assertTrue(availability["probe"]["stale"])
        self.assertEqual(availability["probe"]["freshness_state"], "stale")

    def test_provider_rows_project_distinct_live_route_conditions(self):
        self.append(record("route-state", time.time() - 1, provider="meta"))
        self.index.ingest_once()
        runtime = {
            "route_environments": ["staging"],
            "disabled_routes": {"staging": {"reason": "operator pause"}},
            "environments": {"staging": {
                "health_state": "degraded", "draining": False,
                "cooldown": "yes", "availability_state": "OPEN",
                "account_rate_limit": {"active": True},
                "scoped_account_rate_limits": {"account-ref": {
                    "active": True, "provider": "meta", "account": "acct-a",
                    "scope_source": "header", "remaining_seconds": 12,
                    "reason": "upstream_429",
                }},
                "model_rate_limits": {"model-ref": {"active": True}, "model-scope": {
                    "active": True, "provider": "meta", "account": "acct-a",
                    "environment": "production", "model": "same-model",
                    "scope_source": "body", "remaining_seconds": 9,
                    "reason": "upstream_429",
                }},
                "queued_by_model": {"same-model": 3},
                "model_capacity": {"same-model": {
                    "active": 1, "concurrency_limit": 1, "ceiling": 32,
                    "paused": True, "paused_remaining_seconds": 4.5,
                    "pause_reason": "429", "latency_basis": "seconds_per_output_token",
                    "latency_contractions": 5,
                }},
            }},
        }
        rows = DashboardData(self.index).providers(
            window="24h", gateway_status=runtime)["providers"]
        item = next(item for item in rows
                     if item["provider"] == "meta")
        route = item["route_runtime"]
        self.assertTrue(route["configured"])
        self.assertTrue(route["disabled"])
        self.assertTrue(route["cooling_down"])
        self.assertTrue(route["throttled"])
        self.assertTrue(route["degraded"])
        self.assertEqual(route["circuit_state"], "open")
        self.assertFalse(route["route_eligible"])
        self.assertIn("request-specific", route["eligibility_scope"])
        self.assertEqual(item["model_admission"], {
            "observed": True, "active": 1, "concurrency_limit": 1,
            "effective_admission_ceiling": None,
            "environment_health_ceiling": None,
            "binding_constraint": "",
            "floor_residency_alarm": False,
            "ceiling": 32, "queued": 3, "paused": True,
            "paused_remaining_seconds": 4.5, "pause_reason": "429",
            "model_rate_limit": {"active": True, "scope": "model",
                "scope_source": "body", "remaining_seconds": 9,
                "reason": "upstream_429"},
            "account_rate_limit": {"active": True, "scope": "account",
                "scope_source": "header", "remaining_seconds": 12,
                "reason": "upstream_429"},
            "latency_basis": "seconds_per_output_token",
            "latency_contractions": 5,
            "latency_contraction_noops": None,
            "recommended_limit": None, "last_capacity_decision": None,
            "capacity_mutation_authority": "", "adaptive_frozen": False,
            "operator_override_limit": None,
            "operator_override_remaining_seconds": None,
            "completed_requests_per_second_last_60s": None,
            "successful_output_tokens_per_second_last_60s": None,
            "queue_timeouts_last_60s": None, "queue_timeout_rate_last_60s": None,
            "queue_timeout_causes_last_60s": None,
            "output_token_evidence_coverage_last_60s": None,
            "queue_pressure_ratio": None, "seconds_at_minimum": None,
            "recovery_block_reason": "",
        })

    def test_provider_latency_percentiles_and_completed_rate(self):
        now = time.time()
        for number, (total, admission, upstream) in enumerate((
                (10, 1, 100), (20, 2, 200), (30, 3, 300), (40, 4, 400))):
            item = record(
                f"latency-{number}", now - 4 + number,
                outcome="upstream_error" if number == 3 else "success")
            item["duration_ms"] = total
            item["admission_wait_ms"] = admission
            item["upstream_service_ms"] = upstream
            self.append(item)
        self.index.ingest_once()
        self.index.ingest_once()

        rows = DashboardData(self.index).providers(window="24h")["providers"]
        row = next(item for item in rows if item["provider"] == "meta")

        self.assertEqual(row["requests"], 4)
        self.assertEqual(row["successes"], 3)
        self.assertEqual(row["errors"], 1)
        self.assertAlmostEqual(
            row["completed_requests_per_second"], 4 / 86400)
        self.assertAlmostEqual(
            row["successful_requests_per_second"], 3 / 86400)
        self.assertTrue(row["latency_sample_complete"])
        self.assertEqual(row["latency_sample_count"], 4)
        self.assertEqual(row["latency_percentile_method"], "nearest_rank")
        self.assertEqual(row["latency_percentiles_ms"]["request_total_ms"], {
            "sample_count": 4, "p50": 20.0, "p95": 40.0, "p99": 40.0})

    def test_provider_summary_includes_incomplete_count_and_last_failure(self):
        failed_at = time.time() - 2
        incomplete = record("provider-incomplete", failed_at,
                            outcome="upstream_incomplete")
        incomplete["gateway_error_code"] = "UPSTREAM_RESPONSE_INCOMPLETE"
        self.append(record("provider-success", failed_at + 0.5,
                           outcome="success"))
        self.append(incomplete)
        self.index.ingest_once()
        rows = DashboardData(self.index).providers(window="24h")["providers"]
        row = next(item for item in rows if item["provider"] == "meta")
        self.assertEqual(row["incomplete_requests"], 1)
        self.assertAlmostEqual(row["last_failure_at"], failed_at)

    def test_provider_errors_exclude_downstream_and_uncertain_outcomes(self):
        now = time.time()
        for index, outcome in enumerate((
                "success", "upstream_error", "client_disconnected",
                "uncertain_outcome", "delivery_failed")):
            self.append(record(f"scope-{index}", now - 5 + index,
                               outcome=outcome))
        for _ in range(5):
            self.index.ingest_once()

        row = next(item for item in DashboardData(self.index).providers(
            window="24h")["providers"] if item["provider"] == "meta")
        self.assertEqual(row["requests"], 5)
        self.assertEqual(row["successes"], 1)
        self.assertEqual(row["errors"], 1)
        self.assertEqual(row["downstream_disconnects"], 1)
        self.assertEqual(row["uncertain_outcomes"], 1)
        self.assertEqual(row["delivery_failures"], 1)

    def test_zero_provider_errors_still_reports_disconnect_and_uncertain_failures(self):
        now = time.time()
        cases = (
            ("outcome-ok", "success"),
            ("outcome-disconnect-a", "client_disconnected"),
            ("outcome-disconnect-b", "client_disconnected"),
            ("outcome-uncertain-a", "uncertain_outcome"),
            ("outcome-uncertain-b", "uncertain_outcome"),
        )
        for offset, (request_id, outcome) in enumerate(cases):
            self.append(record(request_id, now - 5 + offset, outcome=outcome))
        while self.index.ingest_once()["backlog"]:
            pass

        data = DashboardData(self.index)
        overview = data.overview(window="24h")
        provider = next(item for item in data.providers(
            window="24h")["providers"] if item["provider"] == "meta")
        self.assertEqual(overview["kpis"]["provider_errors"], 0)
        self.assertEqual(overview["kpis"]["non_success_requests"], 4)
        self.assertEqual(overview["outcome_breakdown"]["counts"][
            "client_disconnect"], 2)
        self.assertEqual(overview["outcome_breakdown"]["counts"][
            "uncertain_outcome"], 2)
        self.assertEqual(provider["errors"], 0)

    def test_overview_metrics_projection_preserves_inclusive_recent_window(self):
        now = time.time()
        self.append(record("metrics-old", now - 60.01, outcome="success"))
        self.append(record("metrics-start", now - 60, outcome="success"))
        self.append(record("metrics-end", now, outcome="upstream_error"))
        while self.index.ingest_once()["backlog"]:
            pass

        metrics = DashboardOverviewMetricsData.project(
            self.index, now - 300, now,
            {"verified_success", "upstream_failure", "unknown"})

        self.assertEqual(metrics["rows"]["requests"], 3)
        self.assertEqual(metrics["recent_requests"], 2)
        self.assertEqual(metrics["outcome_counts"], {
            "verified_success": 2, "upstream_failure": 1, "unknown": 0,
        })

    def test_overview_headline_splits_upstream_failures_from_disconnects(self):
        now = time.time()
        cases = (
            ("split-ok", "success", ""),
            ("split-up-a", "upstream_error", ""),
            ("split-up-b", "upstream_error", ""),
            ("split-disc-a", "client_disconnected", "hermes-c"),
            ("split-disc-b", "client_disconnected", "hermes-c"),
            ("split-unc", "uncertain_outcome", "hermes-c"),
            ("split-closed", "success", "hermes-c"),
        )
        for offset, (request_id, outcome, client) in enumerate(cases):
            kwargs = {"client": client}
            if request_id == "split-closed":
                kwargs["downstream_outcome"] = "closed_after_delivery"
            self.append(record(request_id, now - 30 + offset,
                               outcome=outcome, **kwargs))
        while self.index.ingest_once()["backlog"]:
            pass

        overview = DashboardData(self.index).overview(window="24h")
        kpis = overview["kpis"]
        # The headline non-success count must decompose exactly: two
        # upstream failures, two downstream disconnects, one uncertain.
        # The post-delivery close stays a success and never inflates it.
        self.assertEqual(kpis["window_requests"], 7)
        self.assertEqual(kpis["non_success_requests"], 5)
        self.assertEqual(kpis["provider_errors"], 2)
        self.assertEqual(kpis["upstream_failure_requests"], 2)
        self.assertEqual(kpis["downstream_disconnect_requests"], 2)
        self.assertEqual(kpis["uncertain_outcome_requests"], 1)
        self.assertEqual(kpis["closed_after_delivery_requests"], 1)

    def test_overview_attributes_disconnects_to_calling_client(self):
        now = time.time()
        cases = (
            ("attr-ok", "success", ""),
            ("attr-up", "upstream_error", ""),
            ("attr-disc-a", "client_disconnected", "hermes-c"),
            ("attr-disc-b", "client_disconnected", "hermes-c"),
            ("attr-unc", "uncertain_outcome", "hermes-c"),
            ("attr-closed", "success", "hermes-c"),
        )
        for offset, (request_id, outcome, client) in enumerate(cases):
            kwargs = {"client": client}
            if request_id == "attr-closed":
                kwargs["downstream_outcome"] = "closed_after_delivery"
            self.append(record(request_id, now - 30 + offset,
                               outcome=outcome, **kwargs))
        while self.index.ingest_once()["backlog"]:
            pass

        attribution = DashboardData(self.index).overview(
            window="24h")["caller_attribution"]
        self.assertFalse(attribution["truncated"])
        by_caller = {row["caller_identity"]: row
                     for row in attribution["callers"]}
        hermes = by_caller["hermes-c"]
        self.assertEqual(hermes["requests"], 4)
        self.assertEqual(hermes["verified_success"], 1)
        self.assertEqual(hermes["upstream_failures"], 0)
        self.assertEqual(hermes["downstream_disconnects"], 2)
        self.assertEqual(hermes["uncertain_outcomes"], 1)
        self.assertEqual(hermes["closed_after_delivery"], 1)
        unattributed = by_caller["unattributed"]
        self.assertEqual(unattributed["requests"], 2)
        self.assertEqual(unattributed["upstream_failures"], 1)
        self.assertEqual(unattributed["downstream_disconnects"], 0)

    def test_provider_row_counts_closed_after_delivery_successes(self):
        now = time.time()
        self.append(record("prov-closed", now - 5, outcome="success",
                           downstream_outcome="closed_after_delivery"))
        self.append(record("prov-ok", now - 4, outcome="success"))
        while self.index.ingest_once()["backlog"]:
            pass

        row = next(item for item in DashboardData(self.index).providers(
            window="24h")["providers"] if item["provider"] == "meta")
        self.assertEqual(row["requests"], 2)
        self.assertEqual(row["successes"], 2)
        self.assertEqual(row["errors"], 0)
        self.assertEqual(row["downstream_disconnects"], 0)
        self.assertEqual(row["closed_after_delivery"], 1)

    def test_idle_configured_route_remains_unverified_not_failed(self):
        readiness = {
            "status": "ready", "configured": True,
            "providers": [{
                "provider": "idle", "role": "optional", "usable": True,
                "verified": False, "evidence_source": "configuration",
                "reason": "Configured route; no inference outcome observed.",
            }],
        }
        status = {
            "route_environments": ["idle"],
            "routes": {"idle": {
                "provider": "meta", "environment": "idle",
                "model_capacity": {"model-a": {}},
            }},
        }
        rows = DashboardData(self.index).providers(
            window="24h", readiness=readiness,
            gateway_status=status)["providers"]
        route = next(item for item in rows if item["environment"] == "idle")
        self.assertEqual(route["requests"], 0)
        self.assertEqual(route["errors"], 0)
        self.assertEqual(route["availability"]["state"], "unverified")
        self.assertIsNone(route["route_runtime"]["route_eligible"])

    def test_overview_outcome_breakdown_preserves_request_attribution(self):
        now = time.time() - 90
        cases = (
            ("out-success", "success", False, ""),
            ("out-upstream", "upstream_error", False, "provider_5xx"),
            ("out-disconnect", "client_disconnected", False, "delivery"),
            ("out-uncertain", "uncertain_outcome", False, "transport"),
            ("out-precommit", "precommit_failed", False, "gateway_precommit"),
            ("out-delivery", "delivery_failed", False, "delivery"),
            ("out-denied", "capacity_rejected", True, "gateway_capacity"),
        )
        for index, (logical_id, outcome, denied, failure) in enumerate(cases):
            item = record(logical_id, now + index, outcome=outcome)
            item["admission_denied"] = denied
            item["failure_category"] = failure
            self.append(item)
        while self.index.ingest_once()["backlog"]:
            pass

        data = DashboardData(self.index)
        overview = data.overview(window="15m")
        counts = overview["outcome_breakdown"]["counts"]
        self.assertEqual(counts["verified_success"], 1)
        self.assertEqual(counts["upstream_failure"], 1)
        self.assertEqual(counts["client_disconnect"], 1)
        self.assertEqual(counts["uncertain_outcome"], 1)
        self.assertEqual(counts["precommit_failure"], 1)
        self.assertEqual(counts["delivery_failure"], 1)
        self.assertEqual(counts["admission_denial"], 1)
        self.assertEqual(overview["outcome_breakdown"]["non_success_count"], 6)
        self.assertAlmostEqual(overview["outcome_breakdown"]["non_success_rate"], 6 / 7)
        filtered = data.requests(window="15m", outcome="admission_denial")
        self.assertEqual([row["request_id"] for row in filtered["requests"]],
                         ["out-denied"])

    def test_provider_percentiles_mark_capped_recent_sample(self):
        from unittest.mock import patch

        now = time.time()
        for number in range(3):
            self.append(record(f"capped-{number}", now - 3 + number))
        self.index.ingest_once()
        self.index.ingest_once()
        with patch("gateway.dashboard_data._LATENCY_SAMPLE_LIMIT", 2):
            rows = DashboardData(self.index).providers(
                window="24h")["providers"]

        row = next(item for item in rows if item["provider"] == "meta")
        self.assertEqual(row["requests"], 3)
        self.assertEqual(row["latency_sample_count"], 2)
        self.assertFalse(row["latency_sample_complete"])
        self.assertEqual(row["latency_sample_limit"], 2)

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

    def test_queue_exposure_uses_explicit_queue_entry_evidence(self):
        now = time.time()
        # Pin samples in one completed 15s bucket so assertions do not depend
        # on whether the test starts across an alignment boundary.
        sample_time = int(now // 15) * 15 - 30 + 1
        uncontended = record("uncontended", sample_time)
        uncontended.update({
            "admission_wait_ms": 0.4, "entered_queue": False,
            "queue_wait_ms": 0.0, "admission_denied": False,
        })
        queued = record("queued", sample_time + 1)
        queued.update({
            "admission_wait_ms": 25.5, "entered_queue": True,
            "queue_wait_ms": 24.0, "admission_denied": False,
        })
        historical = record("historical", sample_time + 2)
        historical["admission_wait_ms"] = 0.2
        for item in (uncontended, queued, historical):
            self.append(item)
        while self.index.ingest_once()["backlog"]:
            pass

        buckets = DashboardData(self.index).timeseries(window="5m")["buckets"]
        populated = next(bucket for bucket in buckets if bucket["requests"])
        self.assertEqual(populated["requests"], 3)
        self.assertEqual(populated["queued_requests"], 1)
        self.assertEqual(populated["unknown_queue_requests"], 1)
        self.assertAlmostEqual(populated["avg_queue_wait_ms"], 24.0)
        self.assertAlmostEqual(populated["avg_admission_wait_ms"], 8.7)

    def test_existing_index_migration_backfills_outcome_and_keeps_queue_unknown(self):
        import sqlite3

        item = record("legacy-denial", time.time() - 60,
                      outcome="capacity_rejected")
        item.update({"failure_category": "gateway_capacity",
                     "admission_denied": True})
        self.append(item)
        self.index.ingest_once()
        connection = sqlite3.connect(self.db)
        try:
            connection.execute("DROP INDEX idx_requests_client_key_success")
            for column in ("outcome_category", "entered_queue", "queue_wait_ms",
                           "admission_denied", "queue_rejection_reason"):
                connection.execute(f"ALTER TABLE requests DROP COLUMN {column}")
            connection.commit()
        finally:
            connection.close()

        upgraded = SQLiteTelemetryIndex(self.log, self.db)
        row = upgraded.query(
            "SELECT outcome_category,entered_queue,queue_wait_ms "
            "FROM requests WHERE logical_id=?", ("legacy-denial",))[0]
        self.assertEqual(row["outcome_category"], "admission_denial")
        self.assertIsNone(row["entered_queue"])
        self.assertIsNone(row["queue_wait_ms"])

    def test_request_cursor_is_window_bound_and_detail_has_attempts(self):
        for n in range(4):
            self.append(record(f"page-{n}", time.time() - 10 + n))
        self.index.ingest_once()
        self.index.ingest_once()
        self.index.ingest_once()
        data = DashboardData(self.index)
        first = data.requests(window="24h", limit=2)
        self.assertEqual(first["requests"][0]["latency_classification"],
                         "PRECOMMIT_WITHHELD")
        self.assertGreater(first["requests"][0]["timestamp"], 1_700_000_000)
        self.assertEqual(set(first["requests"][0]), {
            "request_id", "timestamp", "provider", "model", "outcome",
            "duration_ms", "admission_wait_ms", "upstream_service_ms",
            "delivery_outcome", "attempt_count", "input_tokens",
            "estimated_input_tokens", "admission_token_weight",
            "cached_input_tokens", "cache_read_provenance",
            "output_tokens", "output_tokens_provenance",
            "cache_write_tokens", "cache_write_provenance",
            "cache_eligible_input_tokens",
            "cache_eligible_input_provenance", "cache_anomaly",
            "context_prompt_estimate", "context_prompt_upper_bound",
            "context_reserved_output_tokens", "context_estimation_basis",
            "context_capacity", "input_policy_limit",
            "input_policy_limit_source",
            "uncached_input_tokens",
            "caller_identity", "caller_identity_mode", "client_key_id",
            "peer_address",
            "peer_port", "source_ip", "source_ip_evidence",
            "client_machine_label", "client_machine_evidence",
            "provider_destination_host", "upstream_peer_address",
            "outbound_local_address", "public_egress_address",
            "outbound_address_evidence", "muse_instance_id",
            "muse_session_id", "resolved_model", "request_fingerprint",
            "input_policy_state", "estimated_request_cost_usd",
            "request_cost_provenance", "request_cost_warning",
            "latency_classification",
        })
        self.assertIsNotNone(first["next_cursor"])
        second = data.requests(window="24h", limit=2, cursor=first["next_cursor"])
        self.assertEqual(len(second["requests"]), 2)
        self.assertNotEqual(first["requests"][0]["request_id"], second["requests"][0]["request_id"])
        with self.assertRaises(ValueError):
            data.requests(window="1h", cursor=first["next_cursor"])
        detail = data.request_detail("page-0")
        self.assertEqual(detail["request"]["attempts"][0]["attempt_id"], "page-0#a1")
        self.assertEqual(detail["request"]["header_latency_ms"], 8)

    def test_request_detail_preserves_provider_request_ids_for_cross_system_join(self):
        item = record("provider-correlation", time.time() - 1, attempts=2)
        item["upstream_request_id"] = "provider-response-2"
        item["physical_attempts"][0]["upstream_request_id"] = "provider-response-1"
        item["physical_attempts"][1]["upstream_request_id"] = "provider-response-2"
        self.append(item)
        self.index.ingest_once()

        data = DashboardData(self.index)
        summary = data.requests(window="24h")["requests"][0]
        self.assertNotIn("upstream_request_id", summary)
        detail = data.request_detail("provider-correlation")["request"]
        self.assertEqual(detail["upstream_request_id"], "provider-response-2")
        self.assertEqual(
            [attempt["upstream_request_id"] for attempt in detail["attempts"]],
            ["provider-response-1", "provider-response-2"],
        )

    def test_request_detail_separates_lifecycle_slots_from_dispatch_evidence(self):
        item = record("dispatch-evidence", time.time() - 1, attempts=1)
        item["lifecycle_attempt_count"] = 2
        item["physical_attempts"][0]["execution_outcome"] = "not_sent"
        self.append(item)
        self.index.ingest_once()

        detail = DashboardData(self.index).request_detail(
            "dispatch-evidence")["request"]
        self.assertEqual(detail["physical_attempt_count"], 1)
        self.assertEqual(detail["lifecycle_attempt_count"], 2)
        self.assertEqual(detail["attempts"][0]["execution_outcome"], "not_sent")

    def test_request_summary_carries_token_diagnostics_for_investigation(self):
        item = record("diag-full", time.time() - 1, read=182_000,
                      write=5_000, eligible=186_800, provenance="reported")
        item["physical_attempts"][0].update({
            "output_tokens": 167,
            "output_tokens_provenance": "reported",
        })
        item.update({
            "actual_input_tokens": 186_800,
            "cache_anomaly": "",
            "context_prompt_estimate": 90_000,
            "context_prompt_upper_bound": 186_800,
            "context_reserved_output_tokens": 4_000,
            "context_estimation_basis": "serialized_upper_bound",
            "context_capacity": "verified",
            "input_policy_limit": 128_000,
            "input_policy_limit_source": "operator",
        })
        self.append(item)
        self.index.ingest_once()
        summary = DashboardData(self.index).requests(window="24h")["requests"][0]
        self.assertEqual(summary["input_tokens"], 186_800)
        self.assertEqual(summary["cached_input_tokens"], 182_000)
        self.assertEqual(summary["output_tokens"], 167)
        self.assertEqual(summary["output_tokens_provenance"], "reported")
        self.assertEqual(summary["cache_write_tokens"], 5_000)
        self.assertEqual(summary["cache_eligible_input_tokens"], 186_800)
        self.assertEqual(summary["cache_anomaly"], "")
        self.assertEqual(summary["context_prompt_upper_bound"], 186_800)
        self.assertEqual(summary["context_reserved_output_tokens"], 4_000)
        self.assertEqual(summary["context_capacity"], "verified")
        self.assertEqual(summary["input_policy_limit"], 128_000)

    def test_fifty_request_summaries_fit_dashboard_response_budget_and_paginate(self):
        now = time.time()
        expected = []
        for number in range(70):
            logical_id = f"wide-{number:03d}"
            expected.append(logical_id)
            item = record(logical_id, now - number * 0.01, attempts=2)
            item["physical_attempts"][0]["padding"] = "x" * 1800
            item["prompt"] = "do not expose" * 200
            self.append(item)
        while self.index.ingest_once()["backlog"]:
            pass

        data = DashboardData(self.index)
        page = data.requests(window="24h", limit=50)
        encoded = json.dumps(page, separators=(",", ":"),
                             ensure_ascii=True).encode("utf-8")
        from gateway.dashboard import _MAX_BODY
        self.assertLess(len(encoded), _MAX_BODY)
        self.assertLessEqual(len(page["requests"]), 50)
        self.assertGreater(len(page["requests"]), 0)
        ids = [item["request_id"] for item in page["requests"]]
        while page["next_cursor"]:
            page = data.requests(window="24h", limit=50,
                                 cursor=page["next_cursor"])
            encoded_page = json.dumps(page, separators=(",", ":"),
                                      ensure_ascii=True).encode("utf-8")
            self.assertLess(len(encoded_page), _MAX_BODY)
            self.assertLessEqual(len(page["requests"]), 50)
            ids.extend(item["request_id"] for item in page["requests"])
        self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(set(ids), set(expected))
        serialized_rows = json.dumps(page.get("requests", []))
        self.assertNotIn("padding", serialized_rows)
        self.assertNotIn("do not expose", serialized_rows)

    def test_response_byte_budget_paginates_from_last_returned_record(self):
        from unittest.mock import patch

        now = time.time()
        expected = []
        for number in range(12):
            logical_id = f"bounded-{number:02d}"
            expected.append(logical_id)
            self.append(record(logical_id, now - number * 0.01))
        while self.index.ingest_once()["backlog"]:
            pass
        data = DashboardData(self.index)
        ids = []
        cursor = ""
        with patch(
                "gateway.dashboard_request_history_data._REQUESTS_RESPONSE_BUDGET",
                3600):
            while True:
                page = data.requests(window="24h", limit=50, cursor=cursor)
                ids.extend(item["request_id"] for item in page["requests"])
                cursor = page["next_cursor"]
                if not cursor:
                    break
                self.assertLess(len(page["requests"]), 50)
        self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(set(ids), set(expected))

    def test_diagnostics_separates_provider_failure_delivery_and_retry(self):
        now = time.time()
        successful_stale_category = record("diag-stale", now - 5)
        successful_stale_category["failure_category"] = "provider_5xx"
        successful_retry = record("diag-retry", now - 4, attempts=2)
        disconnected = record("diag-disconnect", now - 3,
                              outcome="client_disconnected")
        uncertain = record("diag-uncertain", now - 2,
                           outcome="uncertain_outcome")
        delivery = record("diag-delivery", now - 1,
                          outcome="delivery_failed")
        provider_failure = record("diag-provider", now,
                                  outcome="upstream_error")
        for item in (successful_stale_category, successful_retry, disconnected,
                     uncertain, delivery, provider_failure):
            self.append(item)
        while self.index.ingest_once()["backlog"]:
            pass

        result = DashboardData(self.index).diagnostics(window="24h")
        by_id = {item["diagnostic_category"]: item
                 for item in result["diagnostics"]}
        self.assertNotIn("diag-stale", {
            item.get("request_id") for item in result["diagnostics"]})
        self.assertIn("downstream_disconnected", by_id)
        self.assertIn("uncertain_outcome", by_id)
        self.assertIn("delivery_failed", by_id)
        self.assertIn("retried_success", by_id)
        self.assertEqual(by_id["retried_success"]["retry_count"], 1)
        self.assertEqual(by_id["provider_5xx"]["final_gateway_outcome"],
                         "upstream_error")
        self.assertEqual(by_id["provider_5xx"]["failure_category"],
                         "provider_5xx")

    def test_live_snapshot_separates_gateway_capacity_from_settled_history(self):
        now = time.time()
        item = record("live-snapshot-one", now - 30, read=None,
                      cache_state="UNKNOWN")
        item["estimated_request_cost_usd"] = 0.0123
        item["request_cost_provenance"] = "estimated"
        self.append(item)

        result = DashboardData(self.index).live_snapshot(
            gateway_status={"shared_budget": {"gateway_active": 2,
                                                "limits": {"gateway_wide": 8}},
                            "queued": 1,
                            "max_concurrent_global": 8},
            status_connected=True)
        self.assertEqual(result["live_capacity"]["active"], 2)
        self.assertEqual(result["live_capacity"]["queued"], 1)
        history = result["settled_history"]
        self.assertEqual(history["completed_requests"], 1)
        self.assertEqual(history["reported_input_token_requests"], 1)
        self.assertEqual(history["estimated_input_token_requests"], 1)
        self.assertEqual(history["reported_output_token_requests"], 1)
        self.assertIsNone(history["reported_cost_usd"])
        self.assertEqual(history["estimated_cost_usd"], 0.0123)
        self.assertIsNone(history["cache_reuse_rate"])
        self.assertEqual(result["gateway_connected"], True)


class DashboardTelemetrySourceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.log = os.path.join(self.tmp.name, "dashboard.jsonl")
        self.db = os.path.join(self.tmp.name, "dashboard.sqlite")
        self.telemetry = DashboardData(SQLiteTelemetryIndex(self.log, self.db))

    def test_source_switch_replaces_index_and_marks_provenance(self):
        from unittest.mock import patch

        from gateway.dashboard_telemetry_source import DashboardTelemetrySource

        source = DashboardTelemetrySource(self.telemetry)
        active_path = os.path.join(self.tmp.name, "gateway.jsonl")
        with patch("gateway.dashboard_index.default_index_path",
                   return_value=os.path.join(self.tmp.name, "index")):
            self.assertTrue(source.select({"request_log_source": {
                "configured": True, "path": active_path}}))

        current = source.current
        self.assertIsNot(current, self.telemetry)
        self.assertEqual(current.index.log_path, active_path)
        self.assertIs(current.index.gateway_source_match, True)

        self.assertTrue(source.select({"request_log_source": {
            "configured": True, "path": active_path}}))
        self.assertIs(source.current, current)

    def test_missing_or_invalid_gateway_source_preserves_selected_index_unknown(self):
        from gateway.dashboard_telemetry_source import DashboardTelemetrySource

        source = DashboardTelemetrySource(self.telemetry)
        self.telemetry.index.gateway_source_match = False

        self.assertFalse(source.select({}))
        self.assertIsNone(self.telemetry.index.gateway_source_match)
        self.assertIs(source.current, self.telemetry)

        self.telemetry.index.gateway_source_match = False
        self.assertFalse(source.select({"request_log_source": {
            "configured": True, "path": "relative/log.jsonl"}}))
        self.assertIsNone(self.telemetry.index.gateway_source_match)
        self.assertIs(source.current, self.telemetry)

    def test_source_selection_without_dashboard_index_does_not_create_one(self):
        from gateway.dashboard_telemetry_source import DashboardTelemetrySource

        source = DashboardTelemetrySource()
        self.assertFalse(source.select({"request_log_source": {
            "configured": True, "path": os.path.join(self.tmp.name, "g.jsonl")}}))
        self.assertIsNone(source.current)


class DashboardLiveSnapshotBuilderTests(unittest.TestCase):
    class Gateway:
        def __init__(self, responses):
            self.responses = responses
            self.calls = []

        def get_json(self, path):
            self.calls.append(("json", path))
            return self.responses[path]

        def get_text(self, path, **kwargs):
            self.calls.append(("text", path, kwargs))
            return 200, "ok"

    class Source:
        def __init__(self, telemetry):
            self.current = telemetry
            self.selected_status = None

        def select(self, status):
            self.selected_status = status

    class Telemetry:
        def __init__(self):
            self.arguments = None

        def live_snapshot(self, **kwargs):
            self.arguments = kwargs
            return {"live_capacity": {"providers": [{"provider": "meta"}]}}

    def test_builds_one_snapshot_and_attaches_credentials_after_successful_read(self):
        from gateway.dashboard_live_snapshot import DashboardLiveSnapshotBuilder

        status = {"request_log_source": {"configured": False}}
        responses = {
            "/__locus_gateway_status": (200, status),
            "/__locus_gateway_readiness": (503, {"ready": False}),
            "/__locus_gateway_batches?limit=50": (200, {"jobs": []}),
            "/__locus_gateway_credentials": (200, {"credentials": []}),
        }
        gateway = self.Gateway(responses)
        telemetry = self.Telemetry()
        source = self.Source(telemetry)
        attached = []
        projected_batches = []
        builder = DashboardLiveSnapshotBuilder(
            gateway_client=gateway, telemetry_source=source,
            batch_projector=lambda payload, body: (
                projected_batches.append((payload, body)) or {"available": True}),
            attach_credentials=lambda providers, payload: attached.append(
                (providers, payload)))

        snapshot = builder.build()

        self.assertEqual(snapshot["live_capacity"]["providers"],
                         [{"provider": "meta"}])
        self.assertEqual(source.selected_status, status)
        self.assertEqual(projected_batches, [({"jobs": []}, status)])
        self.assertEqual(attached, [(
            [{"provider": "meta"}], {"credentials": []})])
        self.assertEqual([call[1] for call in gateway.calls], [
            "/__locus_gateway_status", "/__locus_gateway_liveness",
            "/__locus_gateway_readiness", "/__locus_gateway_batches?limit=50",
            "/__locus_gateway_credentials"])
        self.assertEqual(telemetry.arguments["readiness"], {"ready": False})
        self.assertEqual(telemetry.arguments["batches"], {"available": True})

    def test_missing_telemetry_returns_unavailable_and_skips_credentials(self):
        from gateway.dashboard_live_snapshot import DashboardLiveSnapshotBuilder

        status = {}
        gateway = self.Gateway({
            "/__locus_gateway_status": (503, status),
            "/__locus_gateway_readiness": (503, {}),
            "/__locus_gateway_batches?limit=50": (503, {}),
        })
        source = self.Source(None)
        attached = []
        builder = DashboardLiveSnapshotBuilder(
            gateway_client=gateway, telemetry_source=source,
            attach_credentials=lambda *args: attached.append(args))

        snapshot = builder.build()

        self.assertEqual(snapshot["error"], "telemetry_unavailable")
        self.assertEqual(snapshot["batches"], {"available": False})
        self.assertFalse(snapshot["gateway_connected"])
        self.assertEqual(attached, [])
        self.assertNotIn(
            ("json", "/__locus_gateway_credentials"), gateway.calls)


class _HistoryProjectionIndex:
    def __init__(self, *, completed, retries, outcomes, rows):
        self.completed = completed
        self.retries = retries
        self.outcomes = outcomes
        self.rows = rows
        self.queries = []

    def query(self, sql, params=()):
        self.queries.append((sql, tuple(params)))
        if "COALESCE(SUM(retry_count)" in sql:
            return [{"requests": self.completed, "retries": self.retries}]
        if "GROUP BY outcome_category" in sql:
            return list(self.outcomes)
        return list(self.rows)


def test_settled_history_keeps_exact_counts_when_payload_sample_truncates():
    from gateway.dashboard_settled_history import DashboardSettledHistoryData

    index = _HistoryProjectionIndex(
        completed=5001, retries=19,
        outcomes=[{"outcome_category": "verified_success", "requests": 4998},
                  {"outcome_category": "upstream_failure", "requests": 3}],
        rows=[{"payload": "{}", "retry_count": 0, "completed": 70.0}
              for _ in range(5000)])

    history = DashboardSettledHistoryData(index).project(
        start=10.0, end=70.0, cache_reuse_rate=0.25,
        cache_evidence_coverage=0.75)

    assert history["completed_requests"] == 5001
    assert history["sampled_requests"] == 5000
    assert history["sample_truncated"] is True
    assert history["requests_per_second"] == 5001 / 60.0
    assert history["retries"] == 19
    assert history["outcomes"] == {
        "verified_success": 4998, "upstream_failure": 3}
    assert history["cache_reuse_rate"] == 0.25
    assert history["cache_evidence_coverage"] == 0.75
    assert "ORDER BY completed DESC LIMIT 5000" in index.queries[2][0]
    assert all(params == (10.0, 70.0) for _sql, params in index.queries)


def test_settled_history_ignores_malformed_negative_and_boolean_usage():
    from gateway.dashboard_settled_history import DashboardSettledHistoryData

    index = _HistoryProjectionIndex(
        completed=4, retries=0, outcomes=[], rows=[
            {"payload": '{"input_tokens":-2,"estimated_input_tokens":true,'
                        '"output_tokens":2.5,"output_tokens_provenance":"reported",'
                        '"estimated_request_cost_usd":true}'},
            {"payload": "not-json"},
            {"payload": "[]"},
            {"payload": '{"estimated_input_tokens":5,"output_tokens":3,'
                        '"output_tokens_provenance":"estimated",'
                        '"estimated_request_cost_usd":-0.2}'},
        ])

    history = DashboardSettledHistoryData(index).project(start=1.0, end=61.0)

    assert history["reported_input_token_requests"] == 0
    assert history["estimated_input_token_requests"] == 1
    assert history["estimated_input_tokens_per_second"] == 5 / 60.0
    assert history["reported_output_token_requests"] == 0
    assert history["estimated_output_token_requests"] == 1
    assert history["estimated_output_tokens_per_second"] == 3 / 60.0
    assert history["estimated_cost_usd"] is None
    assert history["estimated_cost_requests"] == 0
    assert history["cost_unavailable_requests"] == 4


class GatewayStatusPayloadBoundTests(unittest.TestCase):
    """The status payload must stay readable by the local control clients.

    The dashboard reads the gateway status through a size-bounded proxy.
    The per-environment view used to embed a complete controller status
    for every installed route, which duplicated every top-level aggregate
    and pushed the payload past the limit the dashboard accepts. That made
    every settings and policy read fail with a 502 and left the
    configuration panels blank.
    """

    def test_per_environment_status_is_bounded_and_keeps_route_evidence(self):
        from gateway.runtime.handler_control import _bounded_environment_status

        controller_status = {
            "environment": "staging",
            "provider_id": "freeinference_staging",
            "endpoint_id": "freeinference_staging",
            "active_upstream": 2,
            "queued": 1,
            "health_state": "healthy",
            "availability_state": "available",
            "draining": False,
            "cooldown": "no",
            "account_rate_limit": {"active": False},
            "model_rate_limits": {},
            "model_capacity": {"model-a": {"paused": False}},
            "circuits": {f"circuit-{index}": {"state": "closed"}
                         for index in range(200)},
            "client_totals": {f"client-{index}": {"requests": 1}
                              for index in range(200)},
            # Top-level aggregates that must not be repeated per route.
            "total_requests": 999,
            "requests_last_60s": 12,
        }
        bounded = _bounded_environment_status(controller_status)
        self.assertEqual(bounded["provider_id"], "freeinference_staging")
        self.assertEqual(bounded["model_capacity"]["model-a"]["paused"], False)
        self.assertEqual(bounded["account_rate_limit"], {"active": False})
        self.assertEqual(bounded["active_upstream"], 2)
        # The unbounded per-route maps are capped, and the cap is
        # reported rather than silently applied.
        self.assertLessEqual(len(bounded["model_capacity"]), 65)
        self.assertLessEqual(len(bounded["client_totals"]), 65)
        # The circuit map is not part of the per-route view at all.
        self.assertNotIn("circuits", bounded)
        # The unbounded aggregate counters are dropped from the per-route
        # view: the primary environment publishes them at the top level.
        self.assertNotIn("total_requests", bounded)
        self.assertNotIn("requests_last_60s", bounded)

    def test_status_payload_fits_the_dashboard_proxy_limit(self):
        from gateway.dashboard import _MAX_BODY
        from gateway.runtime.handler_control import _bounded_environment_status

        # A controller status shaped like the real one, repeated for the
        # seven routes the live gateway installs.
        controller_status = {
            "environment": "route",
            "provider_id": "provider-a",
            "endpoint_id": "provider-a",
            "active_upstream": 0,
            "queued": 0,
            "health_state": "healthy",
            "availability_state": "available",
            "draining": False,
            "cooldown": "no",
            "account_rate_limit": {"active": False, "retry_after": 0},
            "model_rate_limits": {f"model-{index}": {"paused": False}
                                  for index in range(40)},
            "model_capacity": {f"model-{index}": {"paused": False,
                                                 "active": False,
                                                 "limit": 8}
                               for index in range(40)},
            "circuits": {f"circuit-{index}": {"state": "closed"}
                         for index in range(100)},
            "client_totals": {f"client-{index}": {"requests": 1, "errors": 0}
                              for index in range(40)},
        }
        environments = {
            f"route-{index}": _bounded_environment_status(controller_status)
            for index in range(7)
        }
        payload = json.dumps({"environments": environments})
        self.assertLessEqual(
            len(payload), _MAX_BODY,
            "per-route status view must fit the dashboard's response limit")


if __name__ == "__main__":
    unittest.main()
def _release_manifest(release, **overrides):
    """A release manifest that declares the deployed artifacts it names."""
    from gateway.runtime.deployment_identity import (
        artifact_digest, deployed_artifacts)

    inventory = deployed_artifacts(release)
    manifest = {
        "release_id": "exact-full-release-id",
        "source_commit": "abc123", "code_identity": "a" * 64,
        "source_identity": "b" * 64,
        "console_scripts_verified": True,
        "console_scripts": ["locus", "locus-dashboard"],
        "files": [{"path": path, "sha256": digest}
                  for path, digest in sorted(inventory.items())],
        "artifact_identity": artifact_digest(inventory,
                                             source_commit="abc123"),
    }
    manifest.update(overrides)
    return manifest


def test_dashboard_release_identity_comes_from_its_verified_venv_root(
        monkeypatch, tmp_path):
    from gateway import dashboard

    release = tmp_path / "release-with-independent-dashboard-id"
    venv = release / "venv"
    (venv / "bin").mkdir(parents=True)
    (release / "gateway").mkdir()
    (release / "gateway" / "dashboard.js").write_text("// entry\n",
                                                       encoding="utf-8")
    (release / "release_manifest.json").write_text(
        json.dumps(_release_manifest(release)), encoding="utf-8")
    monkeypatch.setattr(dashboard.sys, "prefix", str(venv))
    monkeypatch.setenv("LOCUS_RELEASE_ID", "misleading-gateway-value")
    assert dashboard.dashboard_release_identity() == "exact-full-release-id"


def test_dashboard_artifact_identity_comes_from_its_verified_manifest(
        monkeypatch, tmp_path):
    from gateway import dashboard

    release = tmp_path / "release-with-verified-artifact-id"
    venv = release / "venv"
    (venv / "bin").mkdir(parents=True)
    (release / "gateway").mkdir()
    (release / "gateway" / "dashboard.js").write_text("// entry\n",
                                                       encoding="utf-8")
    manifest = _release_manifest(release)
    (release / "release_manifest.json").write_text(
        json.dumps(manifest), encoding="utf-8")
    monkeypatch.setattr(dashboard.sys, "prefix", str(venv))
    assert dashboard.dashboard_artifact_identity() == manifest["artifact_identity"]


def test_dashboard_release_identity_is_withheld_when_an_artifact_changed(
        monkeypatch, tmp_path):
    """A dashboard serving altered assets must not name its release."""
    from gateway import dashboard

    release = tmp_path / "release-with-altered-assets"
    venv = release / "venv"
    (venv / "bin").mkdir(parents=True)
    (release / "gateway").mkdir()
    asset = release / "gateway" / "dashboard.js"
    asset.write_text("// entry\n", encoding="utf-8")
    (release / "release_manifest.json").write_text(
        json.dumps(_release_manifest(release)), encoding="utf-8")
    asset.write_text("// altered\n", encoding="utf-8")
    monkeypatch.setattr(dashboard.sys, "prefix", str(venv))
    assert dashboard.dashboard_release_identity() == "unknown"
    assert dashboard.dashboard_artifact_identity() == "unknown"


def test_dashboard_release_identity_is_unknown_without_verified_manifest(
        monkeypatch, tmp_path):
    from gateway import dashboard

    venv = tmp_path / "unverified" / "venv"
    venv.mkdir(parents=True)
    monkeypatch.setattr(dashboard.sys, "prefix", str(venv))
    monkeypatch.setenv("LOCUS_RELEASE_ID", "must-not-be-trusted")
    assert dashboard.dashboard_release_identity() == "unknown"


def test_timeseries_projector_pins_aligned_bounds_filters_and_empty_shape():
    captured = {}

    class Index:
        def query(self, sql, params):
            captured["sql"] = sql
            captured["params"] = params
            return []

    def where_for(start, end, provider, model):
        captured["bounds"] = (start, end)
        captured["filter"] = (provider, model)
        return "provider=? AND model=?", [provider, model]

    projection = DashboardTimeseriesData.project(
        Index(), end=103, seconds=60, interval=15,
        provider="provider-a", model="model-a", where_for=where_for,
        utc=lambda stamp: f"utc:{int(stamp)}", number=lambda value: value)

    assert (projection["start"], projection["end"]) == (30, 90)
    assert captured["bounds"] == (30, 90)
    assert captured["filter"] == ("provider-a", "model-a")
    assert captured["params"] == [15, 15, "provider-a", "model-a"]
    assert "FROM requests WHERE provider=? AND model=? GROUP BY bucket" in captured["sql"]
    assert projection["measurement_window"] == {
        "start": "utc:30", "end": "utc:90", "interval_seconds": 15}
    assert len(projection["buckets"]) == 4
    bucket = projection["buckets"][0]
    assert bucket == {
        "timestamp": "utc:30", "requests": 0, "successes": 0,
        "failures": 0, "queued_requests": 0,
        "unknown_queue_requests": 0, "admission_denials": 0,
        "avg_queue_wait_ms": None, "avg_admission_wait_ms": None,
        "outcomes": {
            "verified_success": 0, "upstream_failure": 0,
            "client_disconnect": 0, "uncertain": 0,
            "precommit_failure": 0, "delivery_failure": 0,
            "admission_denial": 0,
        },
        "avg_provider_ms": None,
    }
