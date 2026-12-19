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
            "tests/unit/core/test_gateway_runtime_coordinator_execute.py",
            "tests/integration/gateway/test_gateway_runtime_execute_live.py",
            "tests/integration/gateway/test_gateway_runtime_cutover_live.py",
            "tests/contract/protocol/test_gateway_responses_incomplete.py",
            "tests/unit/core/test_gateway_runtime_coordinator_guard.py",
            "tests/unit/routing/test_gateway_runtime_routing.py",
            "tests/unit/core/test_gateway_runtime_lifecycle.py",
            "tests/integration/gateway/test_locus_stub_runaway.py",
            "tests/integration/gateway/test_locus_stub_integration.py",
            "tests/integration/gateway/test_r30_integrated_closure.py",
            "tests/integration/gateway/test_r31_vertical_acceptance.py",
            "tests/integration/gateway/test_r32_vertical_acceptance.py",
            "tests/integration/batch/test_batch_inference.py",
            "tests/unit/core/test_gateway_failure_observations.py",
            "tests/unit/routing/test_retry_backoff_cancel.py",
            "tests/unit/routing/test_wp_r_retry_park_plumbing.py",
            "tests/integration/gateway/test_compound_streaming_retry.py",
            "tests/unit/accounting/test_retry_budget_isolation.py",
            "tests/contract/security/test_capacity_authority.py",
            "tests/integration/authority/test_capacity_binding.py",
            "tests/integration/authority/test_go_opid_replay.py",
            "tests/integration/authority/test_go_authority_acquire.py",
            "tests/integration/authority/test_go_authority_live.py",
            "tests/integration/authority/test_go_observe_ticket.py",
            "tests/integration/authority/test_go_authority_client_slice_b.py",
            "tests/integration/authority/test_go_capacity_plane_boundaries.py",
            "tests/integration/authority/test_go_liability_compensation.py",
            "tests/contract/protocol/test_go_sse_settlement.py",
            "tests/integration/authority/test_go_retry_429_end_to_end.py",
            "tests/integration/authority/test_go_retry_reconnect_end_to_end.py",
            "tests/integration/authority/test_go_bounded_handoff.py",
            "tests/integration/authority/test_go_fairness_soak.py",
            "tests/integration/authority/test_go_handoff_failclosed.py",
            "tests/integration/authority/test_go_liability_handoff_identity.py",
            "tests/integration/authority/test_go_lease_supervision.py",
            "tests/integration/authority/test_go_lease_supervisor_sync.py",
            "tests/contract/security/test_go_recovery_domain_authority.py",
            "tests/integration/authority/test_go_recovery_completeness.py",
            "tests/integration/authority/test_go_journal_compaction.py",
            "tests/integration/authority/test_go_journal_durability_gaps.py",
            "tests/integration/authority/test_go_recovery_claim_workflow.py",
            "tests/integration/authority/test_go_separate_identity_integration.py",
            "tests/integration/authority/test_go_sidecar_qualification.py",
            "tests/contract/operator/test_go_capacity_inspector_e2e.py",
            "tests/contract/operator/test_go_operator_broker_identity.py",
            "tests/contract/operator/test_operator_broker_unit.py",
            "tests/acceptance/deployment/test_release_manifest.py",
            "tests/integration/authority/test_concurrency_shadow.py",
        ),
    },
    "batch": {
        "gate": "B + focused high-risk verification",
        "focus": "asynchronous batch inference: HTTP surface, ownership, cancellation, operator controls",
        "tests": (
            "tests/integration/batch/test_batch_submission_envelope.py",
            "tests/integration/batch/test_batch_inference.py",
            "tests/integration/batch/test_batch_inference_http.py",
            "tests/integration/batch/test_batch_execution_http.py",
            "tests/integration/batch/test_batch_go_authority.py",
            "tests/integration/batch/test_batch_hybrid_foundations.py",
            "tests/integration/batch/test_batch_openrouter_executor.py",
            "tests/integration/batch/test_batch_native_executors.py",
            "tests/integration/batch/test_batch_lifecycle_correctness_and_recovery.py",
            "tests/integration/batch/test_batch_durable_budget_settlement.py",
            "tests/integration/batch/test_batch_durable_spending_enforcement.py",
            "tests/integration/batch/test_batch_hardening.py",
            "tests/integration/batch/test_batch_provider_profiles_and_scheduling.py",
            "tests/integration/dashboard/test_gateway_dashboard.py",
            "tests/integration/batch/test_batch_headroom_guard.py",
            "tests/integration/batch/test_batch_go_headroom.py",
            "tests/integration/batch/test_batch_native_go_authority.py",
            "tests/unit/core/test_headroom_permit_handoff.py",
            "tests/integration/batch/test_batch_runtime_policy.py",
            "tests/integration/batch/test_batch_submission_limits.py",
            "tests/integration/batch/test_r28_microbatch_and_affinity.py",
        ),
    },
    "http_delivery": {
        "gate": "B + focused high-risk verification",
        "focus": "stream transport, response delivery, and SSE semantics",
        "tests": (
            "tests/integration/gateway/test_gateway_runtime_streaming.py",
            "tests/integration/gateway/test_tool_name_streaming.py",
            "tests/unit/core/test_sse_unification.py",
            "tests/unit/core/test_gateway_runtime_coordinator_execute.py",
            "tests/unit/core/test_gateway_failure_observations.py",
            "tests/integration/gateway/test_streaming_wire_framing.py",
            "tests/unit/core/test_transport_cancel.py",
            "tests/integration/gateway/test_compound_streaming_retry.py",
        ),
    },
    "precommit": {
        "gate": "B + focused high-risk verification",
        "focus": "precommit races, commitment, and accounting outcomes",
        "tests": (
            "tests/integration/gateway/test_precommit_gate_race.py",
            "tests/integration/gateway/test_precommit_accounting.py",
            "tests/integration/gateway/test_precommit_failclosed.py",
            "tests/integration/gateway/test_precommit_semantic_stream.py",
        ),
    },
    "handler_scope": {
        "gate": "B + focused high-risk verification",
        "focus": "persistent request isolation, identity, and authorization",
        "tests": (
            "tests/unit/core/test_gateway_handler_request_scope.py",
            "tests/contract/security/test_security_integration.py",
        ),
    },
    "security": {
        "gate": "B + focused high-risk verification",
        "focus": "caller identity, authorization, outbound secrets, and credential isolation",
        "tests": (
            "tests/unit/core/test_client_api_keys.py",
            "tests/unit/core/test_client_api_keys_shared.py",
            "tests/unit/core/test_client_api_keys_sqlite.py",
            "tests/contract/security/test_security_effective_access.py",
            "tests/contract/security/test_security_file_secret_backends.py",
            "tests/contract/security/test_security_principal.py",
            "tests/contract/security/test_security_config.py",
            "tests/contract/operator/test_service_profile.py",
            "tests/contract/security/test_gateway_runtime_security.py",
            "tests/contract/security/test_security_integration.py",
            "tests/contract/security/test_security_model_scope.py",
            "tests/contract/security/test_gateway_transport_security.py",
            "tests/contract/security/test_dashboard_security_hardening.py",
            "tests/contract/security/test_credential_isolation_startup.py",
            "tests/contract/security/test_security_credentials.py",
            "tests/unit/core/test_client_key_targets.py",
            "tests/contract/security/test_client_key_principal_identity.py",
            "tests/contract/security/test_gateway_credentials_recipient.py",
            "tests/contract/security/test_provider_credential_adapter.py",
            "tests/contract/security/test_credential_rotation_policy.py",
            "tests/contract/security/test_credential_native_host.py",
            "tests/integration/dashboard/test_gateway_dashboard.py",
            "tests/unit/accounting/test_opencode_go_usage.py",
            "tests/integration/security/test_r25_authenticated_credentials.py",
            "tests/contract/security/test_r29_cache_scope_isolation.py",
            "tests/unit/core/test_opencode_catalog.py",
            "tests/contract/protocol/test_gateway_muse_compatibility.py",
            "tests/unit/core/test_source_attribution.py",
            "tests/unit/core/test_state_paths.py",
        ),
    },
    "routing": {
        "gate": "B + focused high-risk verification",
        "focus": "bound targets, model preservation, fallback authorization, and adapter capabilities",
        "tests": (
            "tests/unit/routing/test_gateway_models_router.py",
            "tests/unit/core/test_target_identity.py",
            "tests/unit/routing/test_gateway_runtime_routing.py",
            "tests/unit/core/test_input_policy.py",
            "tests/contract/security/test_security_config.py",
            "tests/unit/routing/test_locus_gateway_provider_routing.py",
            "tests/unit/admission/test_gateway_target_admission_scope.py",
            "tests/unit/routing/test_gateway_runtime_providers.py",
            "tests/unit/routing/test_gateway_providers.py",
            "tests/unit/routing/test_gateway_providers_meta.py",
            "tests/unit/routing/test_gateway_providers_openrouter_nim.py",
            "tests/unit/routing/test_gateway_providers_typesafe.py",
            "tests/unit/routing/test_gateway_providers_aggregators.py",
            "tests/unit/core/test_opencode_http_endpoints.py",
            "tests/unit/accounting/test_opencode_go_usage.py",
            "tests/unit/core/test_opencode_catalog.py",
            "tests/contract/protocol/test_freeinference_namespace_tools.py",
            "tests/unit/core/test_tool_name_translation.py",
            "tests/unit/core/test_cache_affinity.py",
            "tests/unit/context/test_r29_context_and_compaction.py",
            "tests/unit/routing/test_r29_cache_locality_and_economics.py",
            "tests/unit/routing/test_openrouter_session_isolation.py",
            "tests/integration/gateway/test_locus_stub_runaway.py",
            "tests/integration/gateway/test_locus_stub_integration.py",
            "tests/integration/gateway/test_r30_integrated_closure.py",
            "tests/integration/gateway/test_r31_vertical_acceptance.py",
            "tests/integration/gateway/test_r32_vertical_acceptance.py",
            "tests/integration/gateway/test_direct_passthrough_races.py",
            "tests/integration/gateway/test_mixed_provider_soak.py",
            "tests/unit/routing/test_provider_error_taxonomy.py",
        ),
    },
    "accounting": {
        "gate": "B + focused high-risk verification",
        "focus": "usage provenance, spend preflight, persistence, and uncertain recovery",
        "tests": (
            "tests/unit/accounting/test_gateway_accounting.py",
            "tests/unit/accounting/test_wp_e_accounting.py",
            "tests/unit/core/test_wp_h_attempt_correlation.py",
            "tests/unit/core/test_input_token_quota.py",
            "tests/unit/accounting/test_accounting_status.py",
            "tests/unit/core/test_gateway_runtime_execute.py",
            "tests/unit/core/test_gateway_runtime_coordinator_execute.py",
            "tests/unit/accounting/test_accounting_multiprocess_envelope.py",
            "tests/unit/accounting/test_opencode_usage_accounting.py",
        ),
    },
    "admission": {
        "gate": "B + focused high-risk verification",
        "focus": "hierarchical counters, fairness, deadlines, and rollback",
        "tests": (
            "tests/unit/admission/test_gateway_admission_hierarchy.py",
            "tests/unit/admission/test_queue_fairness.py",
            "tests/unit/admission/test_gateway_admission_deadlines.py",
            "tests/unit/core/test_adaptive_capacity_planner.py",
            "tests/unit/routing/test_adaptive_governor_recovery.py",
            "tests/unit/admission/test_admission_bounds.py",
            "tests/unit/core/test_gateway_failure_observations.py",
            "tests/unit/core/test_rate_limit_scopes.py",
            "tests/unit/admission/test_admission_target_failure_ledger.py",
            "tests/unit/admission/test_admission_target_scopes.py",
            "tests/unit/admission/test_admission_target_pauses.py",
            "tests/unit/admission/test_admission_client_totals.py",
            "tests/unit/admission/test_admission_races.py",
            "tests/unit/admission/test_admission_circuit_probe_race.py",
            "tests/integration/authority/test_go_circuit_probe_claim.py",
            "tests/integration/batch/test_batch_headroom_guard.py",
            "tests/unit/core/test_adaptive_shadow_compare.py",
            "tests/contract/operator/test_capacity_inspector.py",
            "tests/unit/admission/test_r27_adaptive_capacity.py",
        ),
    },
    "worker_pool": {
        "gate": "B + focused high-risk verification",
        "focus": "bounded HTTP handlers, ingress/execution handoff, overload, and shutdown drain",
        "tests": (
            "tests/unit/core/test_wp_a_exec_lifecycle.py",
            "tests/unit/admission/test_wp_b_admission.py",
            "tests/contract/protocol/test_wp_g_workerpool_contract.py",
            "tests/unit/admission/test_wp_r_retry_and_reservation.py",
            "tests/integration/gateway/test_gateway_runtime_shutdown.py",
        ),
    },
    "publication": {
        "gate": "B + focused high-risk verification",
        "focus": "atomic generation install, serialized registry effects, durable source updates, and readiness",
        "tests": (
            "tests/unit/core/test_gateway_runtime_composition.py",
            "tests/unit/core/test_gateway_runtime_entrypoint.py",
            "tests/integration/gateway/test_gateway_runtime_reload.py",
            "tests/unit/config/test_gateway_config_document.py",
            "tests/contract/security/test_credential_health_persistence.py",
            "tests/unit/admission/test_startup_admission.py",
            "tests/integration/gateway/test_reload_generation_fencing.py",
            "tests/integration/authority/test_go_policy_publication.py",
            "tests/integration/authority/test_go_policy_install.py",
            "tests/integration/authority/test_go_authority_readiness.py",
            "tests/unit/core/test_wp_c_readiness_projection.py",
            "tests/unit/core/test_serving_readiness_projection.py",
            "tests/unit/core/test_operator_status.py",
            "tests/contract/operator/test_go_operator_broker_identity.py",
            "tests/contract/operator/test_operator_broker_resolution.py",
        ),
    },
    "provider_health": {
        "gate": "B + focused high-risk verification",
        "focus": "opt-in provider metadata probes, health evidence isolation, and shutdown",
        "tests": (
            "tests/unit/routing/test_provider_probe_scheduler.py",
            "tests/unit/core/test_gateway_runtime_composition.py",
            "tests/integration/gateway/test_gateway_runtime_serve.py",
        ),
    },
    "transport_security": {
        "gate": "B + focused high-risk verification",
        "focus": "generation-pinned outbound policy, fail-closed pinning, and connection reuse isolation",
        "tests": (
            "tests/unit/core/test_gateway_runtime_coordinator_execute.py",
            "tests/contract/security/test_gateway_transport_security.py",
            "tests/integration/gateway/test_gateway_transport_keepalive.py",
            "tests/unit/core/test_transport_tls_diagnostics.py",
            "tests/integration/transport/test_r26_vector_transport.py",
        ),
    },
    "dashboard_telemetry": {
        "gate": "B — dashboard read model, cache evidence, and browser boundary",
        "focus": "bounded history indexing, provider-correct cache metrics, dashboard data endpoints, and settings origin checks",
        "tests": (
            "tests/integration/dashboard/test_dashboard_telemetry.py",
            "tests/unit/core/test_cache_states.py",
            "tests/unit/core/test_cache_states_http.py",
            "tests/unit/core/test_gateway_observability.py",
            "tests/integration/dashboard/test_gateway_dashboard.py",
            "tests/contract/security/test_dashboard_credential_controller.py",
            "tests/integration/dashboard/test_dashboard_route_controller.py",
            "tests/integration/dashboard/test_dashboard_operator_read_controller.py",
            "tests/integration/dashboard/test_dashboard_opencode_go_usage_controller.py",
            "tests/integration/dashboard/test_dashboard_opencode_catalog_controller.py",
            "tests/integration/dashboard/test_dashboard_assets.py",
            "tests/integration/batch/test_dashboard_batch_projection.py",
            "tests/unit/accounting/test_opencode_go_usage.py",
            "tests/unit/core/test_opencode_catalog.py",
            "tests/integration/dashboard/test_dashboard_modules.py",
            "tests/contract/operator/test_capacity_report.py",
            "tests/integration/gateway/test_locus_gateway_integration.py",
            "tests/acceptance/packaging/test_gateway_packaging.py",
            "tests/unit/core/test_source_attribution.py",
        ),
        "commands": (
            "python3 -m compileall -q gateway locus_gateway.py fi_gateway.py",
            "node --check gateway/dashboard.js",
            "for module in gateway/dashboard_modules/*.js; do node --check \"$module\" || exit 1; done",
            "PYTHONPATH=. python3 ops/smoke_dashboard_browser.py",
            "git diff --check",
        ),
    },
    "imports": {
        "gate": "A — fast",
        "focus": "syntax, import integrity, duplicate policy authorities, repository layout",
        "commands": (
            "python3 -m compileall -q gateway locus_gateway.py fi_gateway.py",
            "git diff --check",
            "python3 verify/check_no_duplicate_authority.py",
            "python3 verify/check_repository_layout.py",
        ),
    },
    "qualification": {
        "gate": "B — staged qualification workflow regressions",
        "focus": "source freezing, dependency impact, test partitioning, evidence reuse, and subprocess safety",
        "tests": ("tests/acceptance/packaging/test_qualification_workflow.py",
                  "tests/unit/core/test_qualification_impact.py",
                  "tests/integration/gateway/test_benchmark_mixed_providers.py",
                  "tests/unit/core/test_staging_capacity_qualification.py",
                  "tests/unit/core/test_stage_release_qualification.py",
                  "tests/acceptance/deployment/test_conv_e_production_state.py",
                  "tests/unit/qualification/test_r24_provider_qualification.py"),
    },
    "operator_control": {
        "gate": "B — deployment recovery and authenticated operator control",
        "focus": "live control-socket discovery, isolated status credentials, and interrupted cutover recovery",
        "tests": ("tests/contract/operator/test_operator_cli.py", "tests/contract/operator/test_control_interface.py",
                  "tests/unit/accounting/test_accounting_status.py",
                  "tests/acceptance/recovery/test_deployment_recovery.py", "tests/acceptance/recovery/test_deployment_journal.py",
                  "tests/acceptance/recovery/test_deployment_transaction.py",
                  "tests/acceptance/deployment/test_deployment_host_preflight.py",
                  "tests/acceptance/deployment/test_deployment_admission_fence.py",
                  "tests/acceptance/deployment/test_deployment_activation.py",
                  "tests/acceptance/deployment/test_deployment_systemd.py",
                  "tests/acceptance/deployment/test_deployment_systemd_activation.py",
                  "tests/acceptance/deployment/test_deployment_readiness.py",
                  "tests/contract/operator/test_service_profile.py", "tests/acceptance/deployment/test_external_ingress_probe.py",
                  "tests/contract/operator/test_operator_go_live.py",
                  "tests/contract/operator/test_operator_authority.py", "tests/contract/operator/test_go_operator_control.py",
                  "tests/contract/operator/test_operator_broker_startup_lock.py",
                  "tests/contract/operator/test_operator_broker_resolution.py",
                  "tests/contract/operator/test_go_operator_broker_identity.py",
                  "tests/acceptance/recovery/test_go_brokered_recovery.py",
                  "tests/acceptance/deployment/test_release_staging_and_legacy_install.py",
                  "tests/acceptance/deployment/test_state_migration.py",
                  "tests/acceptance/deployment/test_deploy_locus.py",
                  "tests/acceptance/deployment/test_deployment_cutover_executor.py",
                  "tests/acceptance/deployment/test_deployment_cutover_live_rehearsal.py",
                  "tests/acceptance/deployment/test_post_cutover_operator_acceptance_loc_r19.py",
                  "tests/acceptance/deployment/test_loc_r20_upgrade_and_recovery_acceptance.py",
                  "tests/acceptance/deployment/test_loc_r21_recovery_and_policy_acceptance.py",
                  "tests/acceptance/deployment/test_loc_r23_dev_ergonomics_and_operator_access.py",
                  "tests/integration/authority/test_qualify_system_go.py",
                  "tests/contract/operator/test_capacity_inspector.py",
                  "tests/contract/operator/test_capacity_report.py",
                  "tests/contract/operator/test_go_capacity_inspector_e2e.py"),
    },
    "cross_authority_capacity": {
        "gate": "B — live physical-admission authority parity",
        "focus": "effective physical-cap decisions through Python and the Go sidecar",
        "tests": ("tests/integration/authority/test_cross_authority_capacity_parity.py",
                  "tests/integration/authority/test_concurrency_shadow.py", "tests/integration/authority/test_go_authority_live.py"),
    },
    "acceptance": {
        "gate": "B — standalone acceptance checks",
        "focus": "independent security, authorization, retry, and destination invariants",
        "commands": ("python3 verify/run_all.py --jobs 2",),
    },
    "packaging": {
        "gate": "C — when installed paths or release behavior change",
        "focus": "declared dependencies, wheel contents, installed imports",
        "tests": ("tests/acceptance/packaging/test_gateway_packaging.py",
                  "tests/contract/security/test_dashboard_security_hardening.py",
                  "tests/unit/config/test_launch_locus_config.py",
                  "tests/acceptance/deployment/test_gateway_system_service_units.py",
                  "tests/unit/core/test_state_paths.py",
                  "tests/acceptance/deployment/test_state_migration.py",
                  "tests/acceptance/deployment/test_release_artifact_identity.py",
                  "tests/acceptance/deployment/test_release_staging_and_legacy_install.py",
                  "tests/acceptance/deployment/test_concurrencyd_service_unit.py",
                  "tests/acceptance/deployment/test_locus_release_activation.py",
                  "tests/acceptance/deployment/test_stage2_provisioning_sequence.py",
                  "tests/acceptance/deployment/test_stage2_negative_gate.py",
                  "tests/contract/operator/test_operator_broker_group_resolution.py",
                  "tests/acceptance/packaging/test_gateway_qualification_unit.py"),
        # The installed-wheel smoke asserts that the PINNED runaway_guard
        # distribution is present AND active in the smoke interpreter. A
        # venv holding only the gateway wheel therefore fails
        # "pinned-runaway-guard-installed" for an environment reason, not a
        # packaging defect. Build and install the pinned guard wheel too,
        # from the pinned commit, so this group measures the real
        # dependency identity the release contract requires.
        # LOC-R35-14: no absolute user paths. The sibling guard checkout is
        # resolved once from RUNAWAY_GUARD_SOURCE (default: the sibling
        # directory of this checkout, per the documented workspace layout);
        # the pin comes from pyproject.toml, not a literal here. Wheel and
        # smoke-venv paths are under the build directory the command creates.
        "commands": (
            "python3 -m pip wheel . --no-deps --no-build-isolation -w \"$LOCUS_BUILD_DIR\"",
            "python3 ops/build_runaway_guard_wheel.py --source \"$RUNAWAY_GUARD_SOURCE\" "
            "--commit \"$(python3 -c 'import tomllib,pathlib;print(tomllib.loads("
            "pathlib.Path(\"pyproject.toml\").read_text())[\"tool\"][\"locus\"]"
            "[\"runaway_guard-commit\"])')\" "
            "--require-commit --outdir \"$LOCUS_BUILD_DIR\"",
            "python3 -m venv \"$LOCUS_BUILD_DIR/venv-smoke\"",
            "\"$LOCUS_BUILD_DIR/venv-smoke/bin/pip\" install --no-index --force-reinstall "
            "\"$LOCUS_BUILD_DIR/runaway_guard-0.1.0-py3-none-any.whl\" "
            "\"$LOCUS_BUILD_DIR/locus_gateway-1.0.0-py3-none-any.whl\"",
            "\"$LOCUS_BUILD_DIR/venv-smoke/bin/pip\" check",
            "\"$LOCUS_BUILD_DIR/venv-smoke/bin/python\" ops/smoke_installed.py "
            "--wheel \"$LOCUS_BUILD_DIR/locus_gateway-1.0.0-py3-none-any.whl\"",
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
        "groups": ["security", "routing", "handler_scope", "publication",
                   "batch"],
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
                  "gateway/retries.py", "gateway/lifecycle*.py",
                  # The capacity inspector reads the admission
                  # controllers' own capacity facts, so it shares their
                  # blast radius.
                  "gateway/capacity_inspector.py"],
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
                  "ops/migrate_locus_state.py",
                  "ops/make_release_manifest.py",
                  "ops/verify_release_manifest.py", "gateway/deployment/**",
                  "gateway/state_paths.py",
                  "ops/release_manifest_lib.py",
                  "ops/capacity_qualification.py",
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
                  "gateway/runtime/composition_go.py",
                  "gateway/runtime/adaptive_capacity_mutator.py",
                  # The capacity inspector is exposed through the
                  # operator control plane, so it shares its blast
                  # radius.
                  "gateway/capacity_inspector.py",
                  "gateway/state_paths.py",
                  # The operator broker performs the OPERATOR-role
                  # mutations under the operator identity, so it shares
                  # the operator control plane's blast radius.
                  "gateway/runtime/operator_broker.py",
                  "ops/run_operator_broker.py",
                  "gateway/deployment/**",
                  "ops/migrate_locus_state.py",
                  # The release installer decides WHERE the units run
                  # from, so it shares the units' deployment blast
                  # radius.
                  "ops/install_locus_release.sh",
                  "ops/systemd/locus-operator-broker.service",
                  "ops/systemd/locus-concurrencyd.service",
                  "ops/deployment_recovery.py"],
        "groups": ["operator_control", "publication"],
        "dependencies": [],
        "endurance": False,
    },
    "qualification-runtime": {
        "paths": ["ops/qualify.py", "ops/test_impact.py",
                  "ops/qualification_pytest_plugin.py",
                  "tests/acceptance/packaging/test_qualification_workflow.py"],
        "groups": ["qualification"],
        "dependencies": [],
        "endurance": False,
    },
    "staging-capacity-qualification": {
        "paths": ["benchmarks/qualify_staging_model_caps.py",
                  "tests/unit/core/test_staging_capacity_qualification.py"],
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
    "tests/contract/operator/test_operator_cli.py": ["operator_control"],
    "tests/acceptance/deployment/test_post_cutover_operator_acceptance_loc_r19.py": ["operator_control", "publication"],
    "tests/acceptance/deployment/test_loc_r20_upgrade_and_recovery_acceptance.py": ["operator_control", "publication"],
    "tests/acceptance/deployment/test_loc_r21_recovery_and_policy_acceptance.py": ["operator_control", "publication"],
    "tests/unit/accounting/test_accounting_status.py": ["accounting", "operator_control"],
    "tests/contract/operator/test_control_interface.py": ["operator_control"],
    "tests/integration/authority/test_go_authority_readiness.py": ["publication"],
    "tests/unit/core/test_wp_c_readiness_projection.py": ["publication"],
    "tests/unit/core/test_serving_readiness_projection.py": ["publication"],
    "tests/unit/core/test_operator_status.py": ["publication"],
    "tests/contract/operator/test_operator_authority.py": ["operator_control"],
    "tests/contract/operator/test_go_operator_control.py": ["operator_control"],
    "tests/acceptance/recovery/test_deployment_recovery.py": ["operator_control"],
    "tests/acceptance/deployment/test_deployment_activation.py": ["operator_control", "packaging"],
    "tests/acceptance/recovery/test_deployment_transaction.py": ["operator_control"],
    "tests/acceptance/deployment/test_deployment_host_preflight.py": ["operator_control"],
    "tests/acceptance/deployment/test_deployment_admission_fence.py": ["operator_control"],
    "tests/acceptance/deployment/test_deployment_systemd.py": ["operator_control"],
    "tests/acceptance/deployment/test_deployment_systemd_activation.py": ["operator_control"],
    "tests/acceptance/deployment/test_deployment_readiness.py": ["operator_control"],
    "tests/acceptance/deployment/test_state_migration.py": ["operator_control", "packaging"],
    "tests/acceptance/deployment/test_deploy_locus.py": ["operator_control"],
    "tests/acceptance/deployment/test_deployment_cutover_executor.py": ["operator_control"],
    "tests/acceptance/deployment/test_deployment_cutover_live_rehearsal.py": ["operator_control"],
    "tests/integration/authority/test_qualify_system_go.py": ["operator_control"],
    "tests/acceptance/deployment/test_release_artifact_identity.py": ["packaging"],
    "tests/acceptance/deployment/test_release_staging_and_legacy_install.py": [
        "operator_control", "packaging"],
    "tests/acceptance/packaging/test_qualification_workflow.py": ["qualification"],
    "tests/unit/core/test_qualification_impact.py": ["qualification"],
    "tests/unit/core/test_stage_release_qualification.py": ["qualification"],
    "tests/acceptance/deployment/test_conv_e_production_state.py": ["qualification"],
    "tests/unit/admission/test_startup_admission.py": ["publication"],
    "tests/unit/core/test_gateway_runtime_entrypoint.py": ["publication"],
    "tests/integration/gateway/test_gateway_integration_phase25.py": ["coordinator", "security", "routing"],
    "tests/unit/core/test_endpoint_policy.py": ["coordinator", "routing", "security", "batch"],
    "gateway/security/endpoint_policy.py": [
        "coordinator", "routing", "security", "batch"],
    "tests/unit/core/test_gateway_runtime_lifecycle.py": ["coordinator"],
    "tests/integration/gateway/test_gateway_runtime_execute_live.py": ["coordinator"],
    "tests/unit/core/test_gateway_failure_observations.py": ["admission", "coordinator", "http_delivery"],
    "tests/unit/core/test_rate_limit_scopes.py": ["admission"],
    # Go provider-health gate, half-open circuit-probe claim ownership,
    # and health identity binding: admission/coordinator boundaries.
    "tests/integration/authority/test_go_provider_health_gate.py": ["admission", "coordinator"],
    "tests/integration/authority/test_go_circuit_probe_claim.py": ["admission"],
    "tests/integration/authority/test_go_health_identity_binding.py": ["admission", "coordinator"],
    "tests/integration/authority/test_go_health_fixtures.py": ["admission"],
    "tests/unit/admission/test_admission_circuit_probe_race.py": ["admission"],
    "tests/unit/core/test_adaptive_go_policy.py": ["admission", "publication"],
    "tests/integration/authority/test_go_override_restart_reconcile.py": ["publication", "operator_control"],
    "tests/acceptance/deployment/test_concurrencyd_service_unit.py": ["publication", "packaging"],
    "tests/contract/security/test_dashboard_security_hardening.py": ["security", "packaging"],
    "tests/unit/core/test_state_paths.py": ["security", "operator_control", "packaging"],
    # The prepared Stage 2 provisioning sequence: the release, the
    # units, the identity drop-ins and the live-deployment boundary.
    "tests/acceptance/deployment/test_stage2_provisioning_sequence.py": ["packaging"],
    # The negative gate's decision helpers: stale evidence and an
    # already-configured unit must not satisfy it.
    "tests/acceptance/deployment/test_stage2_negative_gate.py": ["packaging"],
    "tests/integration/authority/test_go_liability_durability.py": ["coordinator"],
    "tests/integration/authority/test_go_domain_eviction.py": ["coordinator"],
    "tests/integration/authority/test_go_lease_supervisor_sync.py": ["coordinator", "admission"],
    "tests/contract/security/test_go_recovery_domain_authority.py": ["coordinator", "publication"],
    "tests/integration/authority/test_go_recovery_completeness.py": ["coordinator", "publication"],
    "tests/integration/authority/test_go_journal_compaction.py": ["coordinator", "publication"],
    # The durable liability journal: the continuation checkpoint, the
    # authority-identity gate, and the append/compaction exclusion.
    "tests/integration/authority/test_go_journal_durability_gaps.py": ["coordinator", "publication"],
    # The brokered operator publication under genuinely distinct
    # process identities.
    "tests/contract/operator/test_go_operator_broker_identity.py": ["publication", "operator_control"],
    "tests/contract/operator/test_operator_broker_resolution.py": ["publication", "operator_control"],
    "tests/acceptance/recovery/test_go_brokered_recovery.py": ["operator_control"],
    "tests/contract/operator/test_operator_broker_unit.py": ["publication", "operator_control",
                                     "packaging"],
    # The broker's startup lock is mandatory: a startup that cannot take
    # the lock must refuse before the socket path is touched.
    "tests/contract/operator/test_operator_broker_startup_lock.py": ["publication", "operator_control"],
    # The shipped broker unit and the shipped runner must agree on how
    # the access group is resolved.
    "tests/contract/operator/test_operator_broker_group_resolution.py": ["publication",
                                                 "operator_control",
                                                 "packaging"],
    "tests/acceptance/packaging/test_gateway_qualification_unit.py": ["packaging", "publication"],
    # The installer's activation must never report a false success, and
    # a failed two-path cutover must restore or report its prior state.
    "tests/acceptance/deployment/test_locus_release_activation.py": ["packaging", "publication"],
    "tests/contract/operator/test_go_operator_socket_routing.py": ["publication", "operator_control"],
    "tests/integration/authority/test_go_separate_identity_integration.py": ["publication", "operator_control"],
    "tests/integration/authority/test_go_socket_directory_access.py": ["publication", "packaging", "operator_control"],
    "tests/integration/authority/test_go_override_persistence.py": ["publication", "operator_control"],
    "tests/unit/core/test_target_identity.py": ["routing", "admission"],
    "tests/unit/core/test_transport_tls_diagnostics.py": ["transport_security"],
    "tests/integration/gateway/test_precommit_failclosed.py": ["precommit", "http_delivery"],
    "tests/integration/gateway/test_locus_stub_runaway.py": ["coordinator", "precommit"],
    "tests/integration/gateway/test_locus_stub_integration.py": ["coordinator", "precommit"],
    "tests/acceptance/packaging/test_gateway_packaging.py": ["packaging"],
    "tests/unit/config/test_launch_locus_config.py": ["packaging"],
    "tests/contract/security/test_security_config.py": ["security", "routing"],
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
    "docs/**/*.md",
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
        "tests/integration/gateway/test_gateway_integration_phase25.py",
        "tests/contract/security/test_security_integration.py",
        "tests/contract/security/test_security_model_scope.py",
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
