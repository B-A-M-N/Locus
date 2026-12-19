# System-Service Deployment and Upgrade Runbook

The **system-service deployment model** is the ordinary production deployment
and upgrade path for Locus. Legacy user-service migration documents under
`ops/DEPLOYMENT_PLAN.md` and `ops/PRODUCTION_ACTIVATION_RUNBOOK.md` are
retained for historical/legacy migration reference only and are not ordinary
upgrade procedures.

## Installed Production Boundaries

- **Immutable applications:** `/usr/local/share/locus/applications/locus-<short-sha>/`
- **Active-release descriptor:** `/usr/local/share/locus/active-release.json` (root-owned, mode `0644`)
- **Sanitized deployment-status projection:** `/usr/local/share/locus/deployment-status.json` (root-owned, mode `0644`)
- **Canonical operator CLI:** `/usr/local/bin/locus`
- **Privileged executor:** `/usr/local/sbin/locus-deploy` (root-owned standalone trusted binary)
- **Production state:** `/var/lib/locus-*` (never stored inside the source checkout)
- **Operator control socket:** `/run/locus-operator/control.sock` (group `locus-operators`)

## Ordinary Upgrade Workflow

1. **Qualify the committed candidate (unprivileged):**
   - `python3 ops/capacity_qualification.py --output .qualification/capacity-<short>.json`
   - `python3 ops/make_release_manifest.py --commit <sha> --capacity-evidence .qualification/capacity-<short>.json --output .qualification/release-attestation-<short>.json`
   - `python3 ops/verify_release_manifest.py .qualification/release-attestation-<short>.json --expect-commit <sha> --require-capacity-evidence`
   - `ulimit -n 4096 && python3 ops/qualify.py --profile candidate --jobs 2`
   - `python3 ops/qualify.py --profile endurance --endurance-check mixed-provider-soak --endurance-check cancellation --endurance-check resource-leak`
2. **Stage the immutable candidate (unprivileged):**
   - `python3 ops/stage_release.py --commit <sha> --out .qualification/staged/<short> --wheel <gw-whl> --guard-wheel <guard-whl> --source-identity <src-id> --python /usr/bin/python3.12`
3. **Rehearse release-pair rollback against the active release (unprivileged):**
   - Compatibility-only: `python3 ops/deploy_locus.py rehearse-rollback --candidate .qualification/staged/<short> --rollback /usr/local/share/locus/applications/<active-release-id> --output .qualification/rollback-rehearsal-<short>.json`
   - The Phase 2 upgrade plan requires the strengthened operational rehearsal: add `--operational` (real processes, real Go authority, real accounting, forward-state-preserving rollback).
4. **Generate and inspect Phase 1 (qualification) and Phase 2 (upgrade) plans (unprivileged):**
   - `python3 ops/deploy_locus.py plan --phase qualification --staged .qualification/staged/<short> --output .qualification/plan-phase1-qualify-<short>.json`
   - `python3 ops/deploy_locus.py plan --phase upgrade --staged .qualification/staged/<short> --rollback-rehearsal .qualification/rollback-rehearsal-<short>.json --expected-policy-fingerprint <live-policy-fingerprint> --output .qualification/plan-phase2-upgrade-<short>.json`
   - `python3 ops/deploy_locus.py inspect --plan <plan.json>`
5. **Apply with the root-owned executor (privileged, operator-authorized):**
   The executor, plan and policy are pinned independently; each privileged step is individually gated by a SHA-256 you compute and check before running it.

   a. **Install the reviewed executor from the approved package:**
      - Compute the approved digest out-of-band (from the approved package, not from the running file) and verify the installed bytes: `sha256sum /usr/local/sbin/locus-deploy`.
      - If they differ, install from the trusted package with the mandatory digest gate: `/usr/bin/python3 ops/locus_deploy_executor.py install-executor --expect-executor-sha256 <approved-executor-sha256>`, then recheck `sha256sum /usr/local/sbin/locus-deploy`.
      - Never pin the older file simply to satisfy the gate.
   b. **Run the accounting preflight against the exact Phase 2 plan (privileged, read-only):**
      - `/usr/local/sbin/locus-deploy preflight-accounting --plan <phase2-plan> --expect-plan-sha256 <sha2>`
      - Require `coherent`. The executor refuses to run preflight (or any plan) unless the running executor matches the plan's `executor_digest` pin.
   c. **Apply Phase 1 (qualification) with its plan SHA gate:**
      - `/usr/local/sbin/locus-deploy apply --plan <phase1-plan> --expect-plan-sha256 <sha1>`
      - Inspect the receipt and confirm the serving identity is unchanged. Replan and reapprove if any assumption changed.
   d. **Apply Phase 2 (upgrade) with its plan SHA gate:**
      - `/usr/local/sbin/locus-deploy apply --plan <phase2-plan> --expect-plan-sha256 <sha2>`
   e. **Verify live state:**
      - `/usr/local/sbin/locus-deploy verify --expect-release-id <release-id>`

   The rollback rehearsal that Phase 2 requires is the strengthened operational rehearsal (real processes, real Go authority, real accounting; see step 3):
   `python3 ops/deploy_locus.py rehearse-rollback --operational --candidate .qualification/staged/<short> --rollback /usr/local/share/locus/applications/<active-release-id> --output .qualification/rollback-rehearsal-<short>.json`
6. **Verify operator access:**
   - Run `locus status && locus doctor` from an authorized login session.
   - Operator provisioning (`locus-operators` group) is a **one-time, idempotent** operation: routine upgrades preserve the existing group GID and membership without recreating the group.
   - If your account was just added to `locus-operators` (or your desktop session predates provisioning), **log out and back in once** so all new terminals inherit `locus-operators` permanently (a new terminal window opened from an existing desktop session may inherit stale credentials). For an immediate single-shell refresh, `newgrp locus-operators` works without any service restart; recurring `newgrp`/`sg`/`sudo` is not part of ordinary operation.
