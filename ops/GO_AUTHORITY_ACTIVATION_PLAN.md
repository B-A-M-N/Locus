# Go-authoritative concurrency activation — controlled milestone plan

Status: PLAN (nothing below has been executed on this host). The active
release remains `locus-4bdf26844e7f` in `python` capacity mode. Owning
contract: `ops/GO_CONCURRENCY_AUTHORITY.md`; deployment runbook:
`ops/PRODUCTION_ACTIVATION_RUNBOOK.md`. Every stage that touches the
live gateway, systemd configuration, or provider traffic requires the
user's explicit per-operation authorization, as in the §6b canary and
cutover walks.

## Objective

Make the Go sidecar (`concurrencyd`) the physical capacity authority
(`LOCUS_CAPACITY_MODE=go`) under separated, non-root service identities,
with its own qualification evidence and standing rollback evidence —
without disturbing the serving Python-mode release until each gate
passes. Python keeps orchestration: auth, routing, adapters, streaming,
retry execution, accounting (§1 of the owning contract).

## Non-goals

- No change to routing, provider adapters, or credential handling.
- No authenticated-client-identity enforcement (separately DEFERRED).
- No rewrite of the Python admission layer; `python` mode remains the
  fallback and the rollback target.

## Current evidence baseline (label each class accurately)

- Go unit + integration suites (`go vet`, `go test -race`, fuzz, live
  sidecar suites per §7 of the owning contract): LABORATORY evidence,
  green as recorded in the contract's open-items log. Does NOT prove
  production process isolation, durable recovery, or broker behavior
  on this host.
- Shadow mode (`test_concurrency_shadow.py`, incl. `xfail` parity
  GO-DISC-04): LABORATORY. Shadow has not soaked against this host's
  live traffic.
- System-level service-account qualification (units
  `ops/systemd/locus-concurrencyd.service`,
  `ops/systemd/locus-operator-broker.service`): OPEN. The service
  accounts do not exist on this host; provisioning needs root.
- Live deployment: python mode, cooperative caller identity, both
  listeners loopback-only (rereview, 2026-11-15).

## Stage 0 — Preconditions and authorization (gate: checklist PASS)

1. User authorizes the milestone and each privileged operation
   (account provisioning and installs are root; request elevation per
   operation, never blanket).
2. Confirm rollback baseline: active release identity aligned, §7 unit
   backups name the recorded rollback release, `recover-previous`
   dry-run fails closed (evidence: ledger 2026-11-15 entry; re-verify,
   do not assume).
3. Freeze the candidate commit; attestation per the detached-attestation
   contract (`make_release_manifest` refuses a dirty tree). The
   sidecar binary's bytes are part of the release identity.
4. Record GO-DISC-04 disposition BEFORE shadow soak: either wire
   Python's believed epoch into the mirror (Stage C work) or ACCEPTED
   RISK with the written boundary (Go fences stale per-request
   generations; Python would admit — divergence is diagnostics-only in
   shadow, but in `go` mode Go's fence wins and is fail-closed).
   **DISPOSITIONED 2026-11-15: ACCEPTED RISK**, with the boundary
   written in `ops/GO_CONCURRENCY_AUTHORITY.md` §8. The divergence is
   preserved deliberately and stays visible in the shadow tally; the
   mirror's own mapping was corrected separately (the mirror sends the
   PUBLISHED POLICY REVISION, never the authority epoch — see the
   contract's §8 entry on the three counters).

## Stage 1 — Build and qualify the release bundle (LABORATORY gate)

- `go vet ./...`; `go test -race -count=1 .` in `concurrency/`;
  fuzz `FuzzDecodeFrame` (bounded fuzztime); record outputs.
- Run the affected `ops/test_impact.py` groups: `coordinator`,
  `publication`, `operator_control` (with `--check` first).
- Build the release with `ops/install_locus_release.sh --binary …`
  into `/usr/local/share/locus/releases/<id>`; the staged bundle's
  digest (including `concurrencyd`) is the release identity; verify the
  installed manifest digests. Label: staged-bundle verification, not
  live behavior.

## Stage 2 — Service-account provisioning (ROOT, individually authorized)

- `ops/provision_concurrencyd_accounts.sh` provisions the dedicated
  `locus-concurrencyd`, `locus-gateway`, and `locus-operator` identities and
  access group. Groups carry socket reachability; numeric UID policies carry
  authority.
- `ops/provision_stage2_authority.sh` stages the immutable release under
  `/usr/local/share/locus/releases/<id>` with `--stage-only` and no active
  pointer or `/usr/local/bin/concurrencyd` change. It then asks the release
  installer to verify that staged bundle and install only the two
  manifest-covered service definitions. Existing differing unit files or
  identity drop-ins cause a refusal rather than overwrite.
- The script creates isolated system state/runtime directories and dedicated
  identity drop-ins, then performs one system `daemon-reload` after all
  definitions are ready. It does not modify user gateway/dashboard units,
  start/stop the Go services, or activate candidate admission policy.
- The serving gateway's control credential is not part of this stage. The
  broker authorizes peers by numeric UID and never handles that credential.
- The read-only preflight accepts an absent `/usr/local/share/locus/current`
  only when explicitly passed `--allow-no-active-release`; normal readiness
  checks continue to require a known active release.

```
ops/provision_stage2_authority.sh --dry-run    # prints, changes nothing
ops/provision_stage2_authority.sh              # provisions (root)
```

The fail-closed startup gate and first Go service start belong to isolated
Stage 3 qualification. No start-then-stop test is performed during Stage 2.

## Stage 3 — Isolated sidecar qualification (no live traffic)

- Start `concurrencyd --durable --ledger-path --state-dir` under its
  account; verify `GetHealth` epoch/policy, recovery gate raised only
  with live state, refused startup on lost ledger (LOSS vs first
  install).
- Run the live-sidecar suites against THIS instance
  (`test_go_authority_live.py`, handoff, reconnect, fairness soak, SSE
  settlement, op-ID replay, lease supervision, recovery transfer with
  two-phase claim).
- Operator broker: start under `locus-operator` with
  `LOCUS_OPERATOR_BROKER_ALLOWED_UIDS`; verify worker-peer refusal at
  the operator socket, broker allow-list, fatal socket-access policy,
  startup lock. Label: LIVE-SIDEAR evidence, capacity plane only.

## Stage 4 — Shadow soak on the live gateway (per-request authorization)

- Set `LOCUS_CAPACITY_MODE=shadow` on the gateway unit (requires
  authorized unit edit + restart; reuse the §6b conventions: bounded
  window, X-Request-ID canaries, content-free evidence).
- Acceptance: no delivery change by construction (`PreviewAcquire` is
  advisory); parity tally shows only the dispositioned GO-DISC-04
  class of divergence; no admission, stream, or accounting regression;
  readiness 200 throughout.
- Exit criterion: a bounded soak window with zero unexplained
  divergence. Record the tally as evidence.

## Stage 5 — Staging cutover (isolated `go` instance)

- Bring up an isolated gateway instance (staging route, synthetic
  credentials, loopback port) pinned to `go` mode with
  `LOCUS_CAPACITY_SOCKET` + `LOCUS_CAPACITY_OPERATOR_SOCKET`.
- Gates: acquire/release/queue/cancel end-to-end through the REAL
  sidecar; kill-restart of the sidecar mid-traffic ⇒ no
  over-admission, recovery gate reconciles via `ClaimRecovery` +
  brokered `Reconcile`; drain (`SetDrain`) fail-closed; typed faults
  (`socket_down`, `publication_mismatch`, `authority_mode_changed`)
  never fall back to Python.
- Rollback drill: flip the instance to `python` mode; confirm clean
  settlement of stragglers and zero stranded reservations.

## Stage 6 — Production cutover (user-authorized, runbook-shaped)

- Transaction walk mirroring `PRODUCTION_ACTIVATION_RUNBOOK.md`:
  backup units, pause/drain, apply
  `LOCUS_CAPACITY_MODE=go`, `LOCUS_OPERATOR_IDENTITY_MODE=split_identity`,
  and socket envs to the gateway unit,
  daemon-reload, restart gateway, startup receipt + route evidence.
- Bounded canary set (individually authorized, §6b conventions): one
  successful inference per funded route, one controlled rejection, one
  queue-promotion observation; verify `GetCapacity`/`GetQueueState`
  reconcile with `locus status`, zero stranded reservations.
- Observation window: readiness gates on `recovery_pending`; monitor
  `admission_wait_ms` vs `entered_queue`/`queue_wait_ms` split
  integrity in evidence records.

## Stage 7 — Standing rollback evidence (created at cutover, kept fresh)

- Mode rollback is a unit-env flip back to `python` + restart: the
  previous release and its unit backups stay the rollback material;
  verify they name the pre-activation release (the stale-backup defect
  found 2026-11-15 is the regression class to re-check).
- Sidecar rollback: `/usr/local/share/locus/current` symlink swap back
  to the prior verified release; previous releases are never deleted
  by error handling.
- Record a `recover-previous`-style fail-closed dry-run for the new
  transaction; archive decision JSONs under
  `~/.local/state/locus/deployment-evidence/`.

## Disposition frame

Each stage closes with dispositions per finding (FIXED /
VERIFIED NON-ISSUE / ACCEPTED RISK / DEFERRED / BLOCKED). The milestone
is NOT complete while any material finding is open; the ledger records
unresolved items visibly. Evidence classes are labeled per record:
LABORATORY, LIVE-SIDECAR, SHADOW-SOAK, STAGING, LIVE.

## Hard blockers (current)

- Root authorization for Stage 2 provisioning. The accounts now EXIST
  on this host with three distinct UIDs (daemon 998, gateway 997,
  operator 996) and the operator is in the `locus-gateway` access
  group, but the rest of the deployment does not: the runtime
  directory, the state directory, the sidecar unit, the broker unit
  and the release tree under `/usr/local/share/locus` are all absent.
  The read-only preflight `ops/check_go_service_identities.py`
  reports that state (6 required checks FAIL) and provisions nothing.
  The SEQUENCE that closes that gap is prepared
  (`ops/provision_stage2_authority.sh`, dry-run verified) and
  unexecuted: it still needs root authorization to run.
- GO-DISC-04 disposition before any shadow soak: **DISPOSITIONED**
  (ACCEPTED RISK, 2026-11-15) — see `ops/GO_CONCURRENCY_AUTHORITY.md`
  §8.
- User authorization for every live-gateway touch (unit edits,
  restarts, canaries).

## Verification status (2026-11-15)

- The Stage 3 ISOLATED sidecar gate now has reproducible evidence:
  `test_go_sidecar_qualification.py` runs the built binary on private
  paths and proves the fail-closed starts (unset identity policy
  refused before any socket is bound; a lost ledger refused instead of
  a silent re-initialization; a second writer refused; the private
  socket's access policy), the SIGKILL restart (the permit survives,
  the recovery gate is raised, new grants are refused until an
  authenticated worker reconciles, the recovered permit is still
  releasable by its owner, no over-admission), and the unresolved
  liability reconciliation against the REAL authority (discharged when
  the authority proves the permit is gone; PRESERVED when a restart
  changed the authority lifetime). Evidence class: LIVE-SIDECAR on
  private paths, run as the invoking user -- NOT under the service
  accounts, so it does not close the Stage 2 identity gate.

- A release candidate can be staged and verified WITHOUT touching the
  running deployment: `ops/install_locus_release.sh --stage-only`
  publishes the complete bundle (code, sidecar executable, and the
  manifest that covers both) under a non-active prefix, creates no
  active-release link, does not touch the sidecar binary path, and
  installs no unit. `--stage-only` and `--unit` are refused together.
- The Stage 2 sequence is PREPARED and dry-run verified against this
  host: the deployed ids resolve from the account database (daemon 998,
  gateway 997, operator 996, socket group 997), the four identity
  drop-ins render with those ids, and the negative gate's expectation
  is confirmed against the real daemon built from this tree: it exits
  1 with `listen: operator authorization policy is not explicit: set
  OperatorUIDs to the operator service identities …` and binds no
  socket. Nothing was provisioned: no account, directory, unit,
  drop-in or file was created, no service was started, and the live
  deployment and its control credential were not touched.
- The legacy installer no longer replaces a path it does not own: a
  link that resolves through the active release is refused and the
  owner is named, a link to anywhere else is refused too, and a real
  legacy executable is still migrated with the previous copy preserved
  first and the new binary built beside the path.
