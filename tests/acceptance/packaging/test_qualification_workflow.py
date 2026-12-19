"""Regression tests for the staged qualification runner."""
from __future__ import annotations

import hashlib
import pathlib
import shutil
import subprocess
import zipfile
from types import SimpleNamespace

from ops import qualify
from ops import qualification_pytest_plugin
from ops.test_impact import endurance_required, select_affected


def test_parallel_and_serial_partition_covers_each_collected_test_once():
    nodeids = [
        "test_alpha.py::test_one",
        "test_alpha.py::test_two",
        "test_beta.py::test_three",
        "test_gateway_toml_main.py::test_fixed_port",
    ]

    workers, serial = qualify._partition_test_files(nodeids, jobs=2)
    assigned = [node for worker in workers for file in worker
                for node in nodeids if node.split("::", 1)[0] == file]
    assigned.extend(node for node in nodeids
                    if node.split("::", 1)[0] in serial)

    assert sorted(assigned) == sorted(nodeids)
    assert len(assigned) == len(set(assigned))
    assert serial == ["test_gateway_toml_main.py"]
    assert qualify._serial_test_partitions(serial) == [
        ("pytest-serial-test_gateway_toml_main", ["test_gateway_toml_main.py"]),
    ]


def test_frozen_snapshot_has_isolated_git_metadata_and_integrity(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "probe.py").write_text("value = 1\n", encoding="utf-8")
    files = ["probe.py"]
    identity = qualify._source_digest(source, files)
    snapshot = qualify._freeze_snapshot(source, files, identity)
    try:
        assert qualify._source_digest(snapshot, files) == identity
        head = subprocess.run(
            ["git", "-C", str(snapshot), "rev-parse", "HEAD"],
            capture_output=True, text=True, check=True).stdout.strip()
        assert len(head) == 40
        check = subprocess.run(
            ["git", "-C", str(snapshot), "diff", "--check"],
            capture_output=True, text=True)
        assert check.returncode == 0, check.stdout + check.stderr
        config = (snapshot / ".git" / "config").read_text(encoding="utf-8")
        assert "remote \"origin\"" not in config
    finally:
        shutil.rmtree(snapshot.parent)


def test_clause_inventory_prefers_locus_tooling_settings_and_keeps_fi_aliases(
        monkeypatch):
    from verify.check_clause_inventory import _environment_setting

    monkeypatch.setenv("FI_GW_GOAL_ID", "legacy-goal")
    monkeypatch.setenv("LOCUS_GOAL_ID", "locus-goal")
    assert _environment_setting(
        "LOCUS_GOAL_ID", "FI_GW_GOAL_ID", "default-goal") == "locus-goal"

    monkeypatch.delenv("LOCUS_GOAL_ID")
    assert _environment_setting(
        "LOCUS_GOAL_ID", "FI_GW_GOAL_ID", "default-goal") == "legacy-goal"

    monkeypatch.delenv("FI_GW_GOAL_ID")
    assert _environment_setting(
        "LOCUS_GOAL_ID", "FI_GW_GOAL_ID", "default-goal") == "default-goal"


def test_clause_index_preserves_original_status_header_source_wording():
    from verify.check_clause_inventory import load_index

    rows = load_index("docs/archive/OBJECTIVE-CLAUSE-INDEX.md")
    assert any(
        row[0] == "130"
        and row[1] == "The gateway defines `X-FI-Gateway-Status-Key` as an internal status credential"
        for row in rows
    )


def test_documentation_check_recognizes_canonical_state_path_settings():
    from verify.check_documented_settings_are_read import (
        _read_through_state_path_resolver,
    )

    source = '''
def _configured_path(name):
    value = gateway_env(name, "")

config = _configured_path("CONFIG_DIR")
runtime = _configured_path("RUNTIME_DIR")
'''
    assert _read_through_state_path_resolver(source, "LOCUS_CONFIG_DIR")
    assert _read_through_state_path_resolver(source, "LOCUS_RUNTIME_DIR")
    assert not _read_through_state_path_resolver(source, "LOCUS_STATE_ROOT")


def test_candidate_wheel_evidence_reuse_revalidates_artifact_digest(tmp_path):
    wheel = tmp_path / "candidate.whl"
    wheel.write_bytes(b"frozen wheel bytes")
    wheel_digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
    first = qualify.Reporter("candidate", "source", "runtime", tmp_path)
    assert first.gate("candidate-wheel", lambda: {
        "exit_code": 0,
        "wheel_path": str(wheel),
        "wheel_sha256": wheel_digest,
        "artifact": wheel.name,
    })

    second = qualify.Reporter("candidate", "source", "runtime", tmp_path)
    assert second.gate("candidate-wheel", lambda: (_ for _ in ()).throw(
        AssertionError("matching wheel evidence should be reused")))
    assert second.reused == ["candidate-wheel"]
    assert second.artifacts["gateway_wheel"]["sha256"] == wheel_digest

    wheel.write_bytes(b"changed wheel bytes")
    third = qualify.Reporter("candidate", "source", "runtime", tmp_path)
    assert third.gate("candidate-wheel", lambda: {
        "exit_code": 0,
        "wheel_path": str(wheel),
        "wheel_sha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
        "artifact": wheel.name,
    })
    assert third.reused == []


SEQPASS_TEST = (
    "tests/contract/security/test_gateway_credentials_recipient.py::"
    "test_actual_seqpass_go_adapter_round_trips_through_gateway_recipient")


def test_documented_optional_integration_skip_is_truthful_and_nonblocking(tmp_path):
    reporter = qualify.Reporter("candidate", "source", "runtime", tmp_path,
                                reuse=False)
    skipped = reporter.gate("pytest-full", lambda: {
        "exit_code": 0,
        "test_counts": {"passed": 2, "failed": 0, "skipped": 1, "timed_out": 0},
        "collected_tests": 3,
        "skipped_test_ids": [SEQPASS_TEST],
        "skipped_test_reasons": {
            SEQPASS_TEST: "Skipped: set SEQPASS_REPO to run cross-repository SeqPass integration"},
    })
    assert skipped is True
    gate = reporter.gates[0]
    assert gate["status"] == "PASS_WITH_OPTIONAL_SKIPS"
    assert gate["detail"]["optional_skipped_test_ids"] == [SEQPASS_TEST]
    assert gate["detail"]["required_skipped_test_ids"] == []
    reporter.artifacts.update({
        "test_counts": {"passed": 2, "failed": 0, "skipped": 1, "timed_out": 0},
        "skipped_test_ids": [SEQPASS_TEST],
        "skipped_test_reasons": gate["detail"]["skipped_test_reasons"],
        "optional_skipped_test_ids": [SEQPASS_TEST],
        "required_skipped_test_ids": [],
    })
    report = reporter.report(missing_gates=[], endurance_required=False)
    assert report["qualification_level"] == "locally release-qualified-with-skips"
    assert report["blocking_gate"] is None
    assert report["skipped_test_ids"] == [SEQPASS_TEST]
    assert report["optional_skipped_test_ids"] == [SEQPASS_TEST]
    open_report = reporter.report(
        missing_gates=["candidate wheel has not run"],
        endurance_required=False)
    assert open_report["qualification_level"] == "locally-qualified-with-open-gates"


def test_unexpected_skip_and_timed_out_tests_block_gate(tmp_path):
    reporter = qualify.Reporter("candidate", "source", "runtime", tmp_path,
                                reuse=False)
    skipped = reporter.gate("pytest-full", lambda: {
        "exit_code": 0,
        "test_counts": {"passed": 2, "failed": 0, "skipped": 1, "timed_out": 0},
        "collected_tests": 3,
        "skipped_test_ids": ["test_required.py::test_security"],
        "skipped_test_reasons": {"test_required.py::test_security": "dependency absent"},
    })
    timed_out = reporter.gate("pytest-timeout", lambda: {
        "exit_code": 0,
        "collected_tests": 3,
        "test_counts": {"passed": 2, "failed": 0, "skipped": 0, "timed_out": 1},
        "not_run_tests": 0,
    })
    assert skipped is False
    assert timed_out is False
    assert [gate["status"] for gate in reporter.gates] == ["INCOMPLETE", "INCOMPLETE"]
    assert reporter.report(missing_gates=[], endurance_required=False)["blocking_gate"] == (
        "pytest-full")


def test_unexpected_skip_overrides_preclassified_optional_pass(tmp_path):
    reporter = qualify.Reporter("candidate", "source", "runtime", tmp_path,
                                reuse=False)
    assert reporter.gate("pytest-full", lambda: {
        "status": "PASS_WITH_OPTIONAL_SKIPS",
        "exit_code": 0,
        "test_counts": {"passed": 2, "failed": 0, "skipped": 1,
                        "timed_out": 0},
        "collected_tests": 3,
        "skipped_test_ids": ["test_required.py::test_security"],
        "skipped_test_reasons": {
            "test_required.py::test_security": "dependency absent",
        },
    }) is False
    assert reporter.gates[0]["status"] == "INCOMPLETE"
    assert reporter.gates[0]["detail"]["required_skipped_test_ids"] == [
        "test_required.py::test_security"]


def test_reporter_rejects_unaccounted_skips_and_collected_tests(tmp_path):
    reporter = qualify.Reporter("affected", "source", "runtime", tmp_path,
                                reuse=False)
    assert reporter.gate("pytest-targeted", lambda: {
        "exit_code": 0,
        "collected_tests": 4,
        "test_counts": {"passed": 2, "failed": 0, "skipped": 1, "timed_out": 0},
        "skipped_test_ids": [],
    }) is False
    assert reporter.gates[0]["status"] == "INCOMPLETE"
    assert reporter.gate("pytest-failed-count", lambda: {
        "status": "PASS",
        "exit_code": 0,
        "collected_tests": 3,
        "test_counts": {"passed": 2, "failed": 1, "skipped": 0, "timed_out": 0},
    }) is False
    assert reporter.gates[1]["status"] == "FAIL"


def test_skip_diagnostic_is_captured_from_the_skip_phase():
    report = SimpleNamespace(
        longreprtext="test setup skipped\nSkipped: set SEQPASS_REPO to run integration",
        longrepr="",)
    assert qualification_pytest_plugin._skip_reason(report) == (
        "Skipped: set SEQPASS_REPO to run integration")


def test_skip_tuple_diagnostic_omits_machine_specific_path():
    report = SimpleNamespace(
        longrepr=("/tmp/checkout/test_optional.py", 12,
                  "Skipped: set SEQPASS_REPO to run integration"),
        longreprtext="",
    )
    assert qualification_pytest_plugin._skip_reason(report) == (
        "Skipped: set SEQPASS_REPO to run integration")


def test_wheel_normalization_removes_build_clock_metadata(tmp_path):
    wheels = [tmp_path / "one.whl", tmp_path / "two.whl"]
    for wheel, timestamp in zip(wheels, ((2026, 1, 1, 0, 0, 0),
                                         (2026, 1, 1, 0, 0, 10))):
        with zipfile.ZipFile(wheel, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr(zipfile.ZipInfo("package.py", date_time=timestamp),
                             b"same wheel member bytes")
    for wheel in wheels:
        qualify._normalize_wheel_timestamps(wheel)

    assert wheels[0].read_bytes() == wheels[1].read_bytes()


def test_mixed_provider_soak_uses_the_benchmark_duration_option():
    command = qualify._mixed_provider_soak_command(
        "benchmarks/benchmark_mixed_providers.py")
    assert command[-2:] == ["--duration-seconds", "300"]


def test_provider_change_expands_transitive_tests_and_endurance():
    path = "gateway/providers/freeinference.py"
    groups, full_suite, tests = select_affected([path])

    assert full_suite is False
    assert endurance_required([path]) is True
    assert "coordinator" in groups
    assert "transport_security" in groups
    assert "tests/unit/routing/test_gateway_runtime_providers.py" in tests
    assert "tests/integration/gateway/test_locus_stub_integration.py" in tests
    assert len(tests) == len(set(tests))


def test_unknown_impact_path_expands_to_full_suite():
    path = "new/runtime-owner.py"
    groups, full_suite, tests = select_affected([path])

    assert "full" in groups
    assert full_suite is True
    assert endurance_required([path]) is True
    assert tests
    assert len(tests) == len(set(tests))
