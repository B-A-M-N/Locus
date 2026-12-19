"""Risk selection regressions for documentation, code, and test fixtures."""
from __future__ import annotations

from ops.test_impact import endurance_required, select_affected


def test_documentation_only_does_not_expand_to_full_suite_or_endurance():
    groups, full_suite, tests = select_affected(["README.md"])

    assert full_suite is False
    assert endurance_required(["README.md"]) is False
    # The runner still includes its standard integration and security checks.
    assert "tests/integration/gateway/test_gateway_integration_phase25.py" in tests
    assert "full" not in groups


def test_operational_guides_and_task_ledger_are_non_executable_documents():
    for path in ("AGENTS.md", "gateway/AGENTS.md", "TASK-LEDGER.md",
                 "handoff.md"):
        _groups, full_suite, _tests = select_affected([path])
        assert full_suite is False, path
        assert endurance_required([path]) is False, path


def test_unknown_executable_change_conservatively_expands_to_full_suite():
    groups, full_suite, tests = select_affected(["new/runtime_owner.py"])

    assert full_suite is True
    assert "full" in groups
    assert tests
    assert endurance_required(["new/runtime_owner.py"]) is True


def test_provider_and_runtime_changes_require_endurance_and_transitive_tests():
    paths = ["gateway/providers/freeinference.py", "gateway/runtime/http.py"]
    groups, full_suite, tests = select_affected(paths)

    assert full_suite is False
    assert endurance_required(paths) is True
    assert {"coordinator", "routing", "transport_security"}.issubset(groups)
    assert "tests/unit/core/test_gateway_runtime_coordinator_execute.py" in tests
    assert "tests/contract/security/test_gateway_transport_security.py" in tests


def test_unknown_test_fixture_expands_test_coverage_without_soak_classification():
    path = "tests/fixtures/shared_http_server.py"
    groups, full_suite, tests = select_affected([path])

    assert full_suite is True
    assert "full" in groups
    assert tests
    # A fixture edit widens regression coverage; it does not change product
    # runtime risk and therefore does not itself require the soak gate.
    assert endurance_required([path]) is False


def test_runtime_fixture_has_declared_integration_coverage():
    groups, full_suite, tests = select_affected(["verify/_harness.py"])

    assert full_suite is False
    assert {"http_delivery", "precommit", "qualification"}.issubset(groups)
    assert "tests/integration/gateway/test_gateway_integration_phase25.py" in tests
    assert endurance_required(["verify/_harness.py"]) is False


def test_documentation_allowlist_does_not_hide_executable_manifests():
    for path in ("pyproject.toml", "new/runtime_manifest.json"):
        _groups, full_suite, _tests = select_affected([path])
        assert full_suite is True, path


def test_qualification_manifest_source_is_not_mistaken_for_a_test_file():
    groups, full_suite, tests = select_affected(["ops/test_impact.py"])

    assert full_suite is False
    assert "qualification" in groups
    assert "tests/unit/core/test_qualification_impact.py" in tests

