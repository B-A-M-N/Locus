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
   - `ulimit -n 4096 && python3 ops/qualify.py --profile candidate --jobs 2 --report-dir <run> --no-reuse`
   - `python3 ops/qualify.py --profile endurance --report-dir <run> --no-reuse --endurance-check mixed-provider-soak --endurance-check cancellation --endurance-check resource-leak`
2. **Stage the immutable candidate (unprivileged):**
   - `python3 ops/stage_release.py --commit <sha> --out .qualification/staged/<short> --wheel <gw-whl> --guard-wheel <guard-whl> --qualification-pair <run>/reports/latest-qualification.json --source-identity <src-id> --python /usr/bin/python3.12`
3. **Rehearse release-pair rollback against the active release (unprivileged):**
   - `python3 ops/deploy_locus.py rehearse-rollback --operational --candidate .qualification/staged/<short> --rollback /usr/local/share/locus/applications/<active-release-id> --output .qualification/rollback-rehearsal-<short>.json`
   - The rehearsal receipt is stamped with `rehearsed_unix` and remains valid
     as operational evidence for **30 days** (with a 10-minute clock-skew
     allowance). A receipt that is missing its timestamp, future-dated, or
     older than 30 days is REJECTED by the executor before any privileged
     effect — rerun the rehearsal when the evidence goes stale. The receipt
     must demonstrate zero production contact (private ports, sockets, state
     directory, synthetic credentials) and an observed authority-protocol
     exchange; a compatibility-only receipt qualifies the artifact as a
     rollback TARGET but never satisfies the operational gate.
4. **Generate and inspect Phase 1 (qualification) and Phase 2 (upgrade) plans (unprivileged):**
   - `python3 ops/deploy_locus.py plan --phase qualification --staged .qualification/staged/<short> --output .qualification/plan-phase1-qualify-<short>.json`
   - `python3 ops/deploy_locus.py plan --phase upgrade --staged .qualification/staged/<short> --rollback-rehearsal .qualification/rollback-rehearsal-<short>.json --expected-policy-fingerprint <live-policy-fingerprint> --output .qualification/plan-phase2-upgrade-<short>.json`
   - `python3 ops/deploy_locus.py inspect --plan <plan.json>`
5. **Apply with the root-owned executor (privileged, operator-authorized):**
   - Verify the approved executor SHA-256 before planning and again before each phase. If installation is needed, use the trusted package with `install-executor --expect-executor-sha256 <approved-executor-sha256>`. Confirm the installed digest. Never run a developer checkout as root.
   - `/usr/local/sbin/locus-deploy apply --plan <phase1-plan> --expect-plan-sha256 <sha1>`
   - Inspect the Phase 1 receipt. Confirm the candidate is installed and the SERVING release identity is unchanged. Stop and reapprove changed plans.
   - **Accounting preflight runs on the EXACT Phase 2 plan**, after Phase 1
     verification and BEFORE the Phase 2 apply. The executor verifies the
     running-versus-plan executor pin and the rollback qualification gate
     BEFORE reading the candidate or issuing preflight evidence; a pin or
     gate mismatch produces NO receipt.
   - `/usr/local/sbin/locus-deploy preflight-accounting --plan <phase2-plan> --expect-plan-sha256 <sha2>`
   - Require a coherent result and separate Phase 2 authorization before cutover.
   - `/usr/local/sbin/locus-deploy apply --plan <phase2-plan> --expect-plan-sha256 <sha2>`
   - `/usr/local/sbin/locus-deploy verify --expect-release-id <release-id>`
6. **Verify operator access:**
   - Run `locus status && locus doctor` from an authorized login session.
   - Operator provisioning (`locus-operators` group) is a **one-time, idempotent** operation: routine upgrades preserve the existing group GID and membership without recreating the group.
   - If your account was just added to `locus-operators` (or your desktop session predates provisioning), **log out and back in once** so all new terminals inherit `locus-operators` permanently (a new terminal window opened from an existing desktop session may inherit stale credentials). For an immediate single-shell refresh, `newgrp locus-operators` works without any service restart; recurring `newgrp`/`sg`/`sudo` is not part of ordinary operation.
