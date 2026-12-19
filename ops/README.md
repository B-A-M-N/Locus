# Locus Operational Tooling (`ops/`)

This directory holds operational entry points and systemd unit templates.
Top-level entry points are intentionally retained at stable paths so release
manifests, systemd units, CI workflows, and operator runbooks remain unbroken.

> **Security boundary:** `ops/locus_deploy_executor.py` is installed as a
> standalone root-owned executable (`/usr/local/sbin/locus-deploy`) and must
> never import arbitrary modules from a user-writable checkout.

## Ownership Map

- **Deployment & cutover:** `deploy_locus.py`, `locus_deploy_executor.py`,
  `deployment_recovery.py`, `locus_cli_launcher.py`, `launch_locus.py`,
  `run_operator_broker.py`, `migrate_client_api_keys.py`, `migrate_locus_state.py`,
  `install_concurrencyd.sh`, `install_locus_release.sh`,
  `provision_concurrencyd_accounts.sh`, `provision_stage2_authority.sh`
- **Qualification & test impact:** `qualify.py`, `qualification_pytest_plugin.py`,
  `test_impact.py`, `run_impact_groups.py`, `capacity_qualification.py`,
  `qualify_system_go.py`, `qualify_live_providers.py`,
  `accounting_policy_preflight.py`, `verify_documentation.py`
- **Packaging & release manifests:** `stage_release.py`, `make_release_manifest.py`,
  `verify_release_manifest.py`, `release_manifest_lib.py`,
  `build_runaway_guard_wheel.py`, `check_packaging_manifest.py`,
  `smoke_installed.py`, `smoke_dashboard_browser.py`
- **Read-only diagnostics & probes:** `check_go_service_identities.py`,
  `probe_external_ingress.py`, `probe_isolated_readiness.py`,
  `probe_operator_control_plane.py`, `probe_production_state.py`
- **Systemd units:** `systemd/`
- **Legacy migration docs (historical reference):** `DEPLOYMENT_LOCK.md`,
  `DEPLOYMENT_PLAN.md`, `GO_AUTHORITY_ACTIVATION_PLAN.md`,
  `GO_CONCURRENCY_AUTHORITY.md`, `PRODUCTION_ACTIVATION_RUNBOOK.md`
  (see `docs/operator/UPGRADE.md` for the current system-service upgrade workflow).
