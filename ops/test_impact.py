#!/usr/bin/env python3
"""Small test-impact manifest for Locus refactoring work.

This maps responsibility changes to existing focused tests. It is a selection
aid, not a test runner or a claim that a listed test passed.
"""

from __future__ import annotations

import argparse
import fnmatch
import json
from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]

GROUPS = {
    "coordinator": {
        "gate": "B + focused high-risk verification",
        "focus": "attempt dispatch, replay prevention, retry, and settlement",
        "tests": (
            "test_gateway_runtime_coordinator_execute.py",
            "test_gateway_runtime_execute_live.py",
            "test_gateway_runtime_coordinator_guard.py",
            "test_gateway_runtime_routing.py",
            "test_gateway_runtime_lifecycle.py",
            "test_locus_stub_runaway.py",
            "test_locus_stub_integration.py",
            "test_batch_inference.py",
        ),
    },
    "batch": {
        "gate": "B + focused high-risk verification",
        "focus": "asynchronous batch inference: HTTP surface, ownership, cancellation, operator controls",
        "tests": (
            "test_batch_inference.py",
            "test_batch_inference_http.py",
            "test_gateway_dashboard.py",
        ),
    },
    "http_delivery": {
        "gate": "B + focused high-risk verification",
        "focus": "stream transport, response delivery, and SSE semantics",
        "tests": (
            "test_gateway_runtime_streaming.py",
            "test_tool_name_streaming.py",
            "test_sse_unification.py",
            "test_gateway_runtime_coordinator_execute.py",
        ),
    },
    "precommit": {
        "gate": "B + focused high-risk verification",
        "focus": "precommit races, commitment, and accounting outcomes",
        "tests": (
            "test_precommit_gate_race.py",
            "test_precommit_accounting.py",
            "test_precommit_failclosed.py",
            "test_precommit_semantic_stream.py",
        ),
    },
    "handler_scope": {
        "gate": "B + focused high-risk verification",
        "focus": "persistent request isolation, identity, and authorization",
        "tests": (
            "test_gateway_handler_request_scope.py",
            "test_security_integration.py",
        ),
    },
    "security": {
        "gate": "B + focused high-risk verification",
        "focus": "caller identity, authorization, outbound secrets, and credential isolation",
        "tests": (
            "test_client_api_keys.py",
            "test_security_principal.py",
            "test_security_config.py",
            "test_gateway_runtime_security.py",
            "test_security_integration.py",
            "test_security_model_scope.py",
            "test_gateway_transport_security.py",
            "test_credential_isolation_startup.py",
            "test_security_credentials.py",
            "test_source_attribution.py",
        ),
    },
    "routing": {
        "gate": "B + focused high-risk verification",
        "focus": "bound targets, model preservation, fallback authorization, and adapter capabilities",
        "tests": (
            "test_gateway_models_router.py",
            "test_gateway_runtime_routing.py",
            "test_input_policy.py",
            "test_security_config.py",
            "test_locus_gateway_provider_routing.py",
            "test_gateway_target_admission_scope.py",
            "test_gateway_runtime_providers.py",
            "test_gateway_providers.py",
            "test_gateway_providers_meta.py",
            "test_gateway_providers_openrouter_nim.py",
            "test_gateway_providers_typesafe.py",
            "test_freeinference_namespace_tools.py",
            "test_tool_name_translation.py",
            "test_locus_stub_runaway.py",
            "test_locus_stub_integration.py",
        ),
    },
    "accounting": {
        "gate": "B + focused high-risk verification",
        "focus": "usage provenance, spend preflight, persistence, and uncertain recovery",
        "tests": (
            "test_gateway_accounting.py",
            "test_wp_e_accounting.py",
            "test_wp_h_attempt_correlation.py",
            "test_input_token_quota.py",
            "test_gateway_runtime_execute.py",
            "test_gateway_runtime_coordinator_execute.py",
            "test_accounting_multiprocess_envelope.py",
        ),
    },
    "admission": {
        "gate": "B + focused high-risk verification",
        "focus": "hierarchical counters, fairness, deadlines, and rollback",
        "tests": (
            "test_gateway_admission_hierarchy.py",
            "test_queue_fairness.py",
            "test_gateway_admission_deadlines.py",
        ),
    },
    "publication": {
        "gate": "B + focused high-risk verification",
        "focus": "atomic generation install, serialized registry effects, and durable-health readiness",
        "tests": (
            "test_gateway_runtime_composition.py",
            "test_gateway_runtime_reload.py",
            "test_credential_health_persistence.py",
            "test_startup_admission.py",
        ),
    },
    "provider_health": {
        "gate": "B + focused high-risk verification",
        "focus": "opt-in provider metadata probes, health evidence isolation, and shutdown",
        "tests": (
            "test_provider_probe_scheduler.py",
            "test_gateway_runtime_composition.py",
            "test_gateway_runtime_serve.py",
        ),
    },
    "transport_security": {
        "gate": "B + focused high-risk verification",
        "focus": "generation-pinned outbound policy, fail-closed pinning, and connection reuse isolation",
        "tests": (
            "test_gateway_runtime_coordinator_execute.py",
            "test_gateway_transport_security.py",
            "test_gateway_transport_keepalive.py",
            "test_transport_tls_diagnostics.py",
        ),
    },
    "dashboard_telemetry": {
        "gate": "B — dashboard read model, cache evidence, and browser boundary",
        "focus": "bounded history indexing, provider-correct cache metrics, dashboard data endpoints, and settings origin checks",
        "tests": (
            "test_dashboard_telemetry.py",
            "test_cache_states.py",
            "test_cache_states_http.py",
            "test_gateway_observability.py",
            "test_gateway_dashboard.py",
            "test_locus_gateway_integration.py",
            "test_gateway_packaging.py",
            "test_source_attribution.py",
        ),
        "commands": (
            "python3 -m compileall -q gateway locus_gateway.py fi_gateway.py",
            "node --check gateway/dashboard.js",
            "PYTHONPATH=. python3 ops/smoke_dashboard_browser.py",
            "git diff --check",
        ),
    },
    "imports": {
        "gate": "A — fast",
        "focus": "syntax, import integrity, duplicate policy authorities",
        "commands": (
            "python3 -m compileall -q gateway locus_gateway.py fi_gateway.py",
            "git diff --check",
            "python3 verify/check_no_duplicate_authority.py",
        ),
    },
    "qualification": {
        "gate": "B — staged qualification workflow regressions",
        "focus": "source freezing, dependency impact, test partitioning, evidence reuse, and subprocess safety",
        "tests": ("test_qualification_workflow.py",
                  "test_qualification_impact.py",
                  "test_benchmark_mixed_providers.py",
                  "test_stage_release_qualification.py",
                  "test_conv_e_production_state.py"),
    },
    "operator_control": {
        "gate": "B — deployment recovery and authenticated operator control",
        "focus": "live control-socket discovery, isolated status credentials, and interrupted cutover recovery",
        "tests": ("test_operator_cli.py", "test_deployment_recovery.py"),
    },
    "acceptance": {
        "gate": "B — standalone acceptance checks",
        "focus": "independent security, authorization, retry, and destination invariants",
        "commands": ("python3 verify/run_all.py --jobs 2",),
    },
    "packaging": {
        "gate": "C — when installed paths or release behavior change",
        "focus": "declared dependencies, wheel contents, installed imports",
        "tests": ("test_gateway_packaging.py",),
        # The installed-wheel smoke asserts that the PINNED runaway_guard
        # distribution is present AND active in the smoke interpreter. A
        # venv holding only the gateway wheel therefore fails
        # "pinned-runaway-guard-installed" for an environment reason, not a
        # packaging defect. Build and install the pinned guard wheel too,
        # from the pinned commit, so this group measures the real
        # dependency identity the release contract requires.
        "commands": (
            "python3 -m pip wheel . --no-deps --no-build-isolation -w /tmp/locus-wheels",
            "python3 ops/build_runaway_guard_wheel.py --source /home/bamn/runaway_guard "
            "--commit ee3969adc03e1ad3fae7c13876873615e42a7844 "
            "--require-commit --outdir /tmp/locus-wheels",
            "python3 -m venv .venv-smoke",
            ".venv-smoke/bin/pip install --force-reinstall "
            "/tmp/locus-wheels/runaway_guard-0.1.0-py3-none-any.whl "
            "/tmp/locus-wheels/locus_gateway-1.0.0-py3-none-any.whl",
            ".venv-smoke/bin/python ops/smoke_installed.py --wheel /tmp/locus-wheels/locus_gateway-1.0.0-py3-none-any.whl",
        ),
    },
    "full": {
        "gate": "C — completed refactoring wave / pre-merge / pre-deployment",
        "focus": "repository regression, acceptance contracts, and diff integrity",
        "commands": (
            "python3 -m pytest -q",
            "python3 verify/run_all.py",
            "git diff --check",
        ),
    },
}

# Executable dependency/risk manifest. A shared abstraction pulls in every
# listed dependent group; path matches are intentionally conservative. Unknown
# source or test paths select the full suite instead of disappearing from the
# affected profile.
COMPONENTS = {
    "gateway-config-and-environment": {
        "paths": ["gateway/config.py", "gateway/config_*.py",
                  "gateway/environment.py", "gateway/config_routes.py"],
        "groups": ["security", "routing", "publication", "handler_scope"],
        "dependencies": [],
        "endurance": True,
    },
    "gateway-credentials-security": {
        "paths": ["gateway/security/**", "gateway/credentials/**"],
        "groups": ["security", "routing", "handler_scope", "publication"],
        "dependencies": ["gateway-config-and-environment"],
        "endurance": False,
    },
    "gateway-routing-provider": {
        "paths": ["gateway/router/**", "gateway/providers/**"],
        "groups": ["routing", "coordinator", "transport_security",
                   "http_delivery", "provider_health"],
        "dependencies": ["gateway-config-and-environment",
                          "gateway-credentials-security"],
        "endurance": True,
    },
    "gateway-admission-accounting": {
        "paths": ["gateway/admission*.py", "gateway/accounting/**",
                  "gateway/retries.py", "gateway/lifecycle*.py"],
        "groups": ["admission", "accounting", "coordinator", "routing"],
        "dependencies": ["gateway-config-and-environment"],
        "endurance": True,
    },
    "gateway-streaming-runtime": {
        "paths": ["gateway/streaming*.py", "gateway/streaming/**",
                  "gateway/runtime/**", "gateway/transport.py",
                  "gateway/transport_outcomes.py"],
        "groups": ["coordinator", "http_delivery", "precommit", "publication",
                   "handler_scope", "transport_security", "accounting"],
        "dependencies": ["gateway-admission-accounting", "gateway-routing-provider"],
        "endurance": True,
    },
    "gateway-observability": {
        "paths": ["gateway/observability/**", "gateway/dashboard*.py",
                  "gateway/dashboard.*", "gateway/dashboard_*",
                  "ops/smoke_dashboard_browser.py"],
        "groups": ["dashboard_telemetry", "provider_health"],
        "dependencies": ["gateway-streaming-runtime"],
        "endurance": False,
    },
    "packaging-release": {
        "paths": ["pyproject.toml", "requirements-lock.txt", "locus_gateway.py",
                  "fi_gateway.py", "ops/launch_locus.py",
                  "ops/smoke_installed.py", "ops/build_runaway_guard_wheel.py",
                  "ops/check_packaging_manifest.py", "ops/stage_release.py",
                  "ops/probe_isolated_readiness.py",
                  "ops/probe_production_state.py", "ops/systemd/**",
                  "deploy/**", "conftest.py"],
        "groups": ["full", "packaging"],
        "dependencies": ["gateway-config-and-environment",
                          "gateway-credentials-security",
                          "gateway-routing-provider",
                          "gateway-admission-accounting",
                          "gateway-streaming-runtime",
                          "gateway-observability"],
        "endurance": False,
    },
    "gateway-operator-control": {
        "paths": ["gateway/control/**", "gateway/runtime/operator_cli.py",
                  "gateway/runtime/operator_control.py",
                  "ops/deployment_recovery.py"],
        "groups": ["operator_control"],
        "dependencies": [],
        "endurance": False,
    },
    "qualification-runtime": {
        "paths": ["ops/qualify.py", "ops/test_impact.py",
                  "ops/qualification_pytest_plugin.py",
                  "test_qualification_workflow.py"],
        "groups": ["qualification"],
        "dependencies": [],
        "endurance": False,
    },
    "verification-runner": {
        "paths": ["verify/**"],
        "groups": ["acceptance", "qualification"],
        "dependencies": [],
        "endurance": False,
    },
    "integration-fixtures": {
        "paths": ["verify/_harness.py"],
        "groups": ["http_delivery", "precommit", "qualification"],
        "dependencies": [],
        "endurance": False,
    },
}

TEST_COMPONENTS = {
    "test_operator_cli.py": ["operator_control"],
    "test_deployment_recovery.py": ["operator_control"],
    "test_qualification_workflow.py": ["qualification"],
    "test_qualification_impact.py": ["qualification"],
    "test_stage_release_qualification.py": ["qualification"],
    "test_conv_e_production_state.py": ["qualification"],
    "test_startup_admission.py": ["publication"],
    "test_gateway_integration_phase25.py": ["coordinator", "security", "routing"],
    "test_gateway_runtime_lifecycle.py": ["coordinator"],
    "test_gateway_runtime_execute_live.py": ["coordinator"],
    "test_transport_tls_diagnostics.py": ["transport_security"],
    "test_precommit_failclosed.py": ["precommit", "http_delivery"],
    "test_locus_stub_runaway.py": ["coordinator", "precommit"],
    "test_locus_stub_integration.py": ["coordinator", "precommit"],
    "test_gateway_packaging.py": ["packaging"],
    "test_security_config.py": ["security", "routing"],
}

# Changes that cannot alter executable gateway behavior. Keep this list
# explicit: arbitrary JSON/YAML/config manifests can affect builds or runtime
# policy and must continue through the conservative unknown-path fallback.
NON_EXECUTABLE_PATHS = (
    "README*",
    "CHANGELOG*",
    "LICENSE*",
    "NOTICE*",
    "AGENTS.md",
    "**/AGENTS.md",
    "TASK-LEDGER.md",
    "handoff.md",
    "docs/*.md",
    "docs/*.rst",
    "docs/*.txt",
    "docs/*.adoc",
    ".qualification/reports/**",
    ".qualification/evidence/**",
)


def _is_non_executable_document(path: str) -> bool:
    return any(fnmatch.fnmatchcase(path, pattern)
               for pattern in NON_EXECUTABLE_PATHS)


def _is_test_or_fixture(path: str) -> bool:
    return (
        path.startswith("test_") or "/test_" in path
        or path.startswith("tests/") or "/tests/" in path
        or "/fixtures/" in path or path.endswith("/conftest.py")
        or path == "conftest.py"
    )


def select_affected(paths: list[str]) -> tuple[list[str], bool, list[str]]:
    """Return deduplicated group names, full-suite fallback, and test paths."""
    selected_groups = set()
    endurance_required = False
    unknown = []
    for raw in paths:
        path = raw.replace("\\", "/").lstrip("./")
        matched = False
        for component in COMPONENTS.values():
            if any(fnmatch.fnmatchcase(path, pattern)
                   for pattern in component["paths"]):
                selected_groups.update(component["groups"])
                endurance_required |= component["endurance"]
                matched = True
        is_test_file = (
            path.startswith("test_")
            or (path.startswith("tests/")
                and Path(path).name.startswith("test_"))
        )
        if is_test_file:
            name = path.rsplit("/", 1)[-1]
            groups = TEST_COMPONENTS.get(name)
            if groups:
                selected_groups.update(groups)
                matched = True
            else:
                unknown.append(path)
        elif not matched and path and not _is_non_executable_document(path):
            unknown.append(path)
    if unknown:
        return sorted(GROUPS), True, sorted({
            test for item in GROUPS.values() for test in item.get("tests", ())
        })
    if not selected_groups:
        selected_groups.add("imports")
    # Expand declared dependencies transitively before selecting tests.
    pending = list(selected_groups)
    expanded = set(selected_groups)
    while pending:
        current_group = pending.pop()
        for component in COMPONENTS.values():
            if current_group not in component["groups"]:
                continue
            for dependency in component["dependencies"]:
                if dependency in COMPONENTS:
                    for group in COMPONENTS[dependency]["groups"]:
                        if group not in expanded:
                            expanded.add(group)
                            pending.append(group)
    selected_groups = expanded
    tests = sorted({
        test for name in selected_groups if name in GROUPS
        for test in GROUPS[name].get("tests", ())
    })
    if "full" in selected_groups:
        return sorted(selected_groups), True, tests
    # Every affected profile includes the live integration and negative
    # authorization boundaries in addition to focused group tests.
    tests.extend([
        "test_gateway_integration_phase25.py",
        "test_security_integration.py",
        "test_security_model_scope.py",
    ])
    return sorted(selected_groups), False, sorted(set(tests))


def endurance_required(paths: list[str]) -> bool:
    """Whether changed executable paths require a deliberate soak gate."""
    required = False
    for raw in paths:
        path = raw.replace("\\", "/").lstrip("./")
        matched = False
        for component in COMPONENTS.values():
            if any(fnmatch.fnmatchcase(path, pattern) for pattern in component["paths"]):
                matched = True
                required |= bool(component["endurance"])
        is_test = _is_test_or_fixture(path)
        if (not matched and not is_test
                and not _is_non_executable_document(path)):
            required = True
    return required


def manifest_document() -> dict:
    return {
        "schema_version": 1,
        "deduplicate_tests": True,
        "unknown_change_policy": "run full suite for unknown executable paths; explicitly listed documentation and generated qualification evidence are ignored",
        "non_executable_paths": list(NON_EXECUTABLE_PATHS),
        "components": COMPONENTS,
        "test_components": TEST_COMPONENTS,
        "groups": {
            name: {**item, "tests": sorted(set(item.get("tests", ())))}
            for name, item in GROUPS.items()
        },
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("group", nargs="?", choices=sorted(GROUPS))
    parser.add_argument("--list", action="store_true", help="list impact groups")
    parser.add_argument("--check", action="store_true", help="verify listed test paths exist")
    parser.add_argument("--json", action="store_true",
                        help="emit the machine-readable dependency/risk manifest")
    parser.add_argument("--changed-files", nargs="*",
                        help="select affected coverage for explicit changed paths")
    args = parser.parse_args(argv)

    if args.json:
        print(json.dumps(manifest_document(), sort_keys=True, indent=2))
        return 0
    if args.changed_files is not None:
        groups, full, tests = select_affected(args.changed_files)
        print(json.dumps({"groups": groups, "full_suite": full,
                          "endurance_required": endurance_required(args.changed_files),
                          "tests": tests}, sort_keys=True, indent=2))
        return 0

    if args.check and args.group is None:
        missing = [
            f"{name}: {path}"
            for name, item in GROUPS.items()
            for path in item.get("tests", ())
            if not (ROOT / path).is_file()
        ]
        if missing:
            for path in missing:
                print(f"missing: {path}", file=sys.stderr)
            return 1
        total = len({path for item in GROUPS.values()
                     for path in item.get("tests", ())})
        print(f"all {total} manifest test references exist")
        return 0

    if args.list or args.group is None:
        for name, item in GROUPS.items():
            print(f"{name}\t{item['gate']}\t{item['focus']}")
        if args.group is None and not args.list:
            return 0
        if args.group is None:
            return 0

    name = args.group
    item = GROUPS[name]
    missing = [path for path in item.get("tests", ()) if not (ROOT / path).is_file()]
    if args.check:
        if missing:
            for path in missing:
                print(f"missing: {path}", file=sys.stderr)
            return 1
        print(f"{name}: all {len(item.get('tests', ()))} test paths exist")
        return 0

    print(f"# {name} — {item['gate']}: {item['focus']}")
    if missing:
        for path in missing:
            print(f"# MISSING TEST: {path}", file=sys.stderr)
        return 1
    tests = item.get("tests", ())
    if tests:
        print("python3 -m pytest -q " + " ".join(tests))
    for command in item.get("commands", ()):
        print(command)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
