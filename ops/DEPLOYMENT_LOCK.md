# Locus deployment lock

## Owner

Single authorized deployment owner: the operator holding this checkout.
No agent working in a separate worktree restarts `fi-gateway.service`
to test its changes.

## Rules

- One authoritative runtime: exactly one `fi-gateway.service` instance
  serves production traffic.
- No overlapping restarts: drain or explicitly terminate in-flight work
  with correct uncertainty accounting before restart; verify readiness
  before returning traffic.
- Candidate qualification runs on an isolated port and isolated state
  directory, never against production sockets/state.
- `ops/qualify.py` writes immutable, source-addressed candidate and endurance
  reports atomically. Only a matching endurance run promotes the pair under
  the qualification promotion lock; `latest-qualification.json` is the single
  authoritative pointer. `ops/stage_release.py` verifies that pair, its full
  source identity, base commit, pinned dependency provenance, required gates,
  and gateway/guard wheel hashes before creating or installing a release.
- `ops/systemd/locus-readiness-probe.timer` schedules a read-only readiness
  and release-identity observation every five minutes. Non-healthy results
  make the oneshot service fail and remain visible in the user journal; it
  never restarts or changes the gateway. Install and enable it only after
  confirming the service user's status-secret path.
- Every deployment records a startup receipt first: source commit,
  release/artifact ID, config fingerprint, dependency revision, PID.
  The running commit must match the qualified release before traffic.

## Current-state capture (required before any cutover)

The active release, PID, and route inventory below are historical
records. Before any cutover, capture the live values from
`systemctl --user show fi-gateway.service -p ExecStart,ExecMainPID` and
the authenticated startup receipt, and record them in the transaction
checkpoint. Reject the cutover on a route-inventory mismatch. Validate
any rollback artifact independently on an isolated port/state; never
fall back automatically to the historically defective rollback release.

## Last qualified release (historical)

- Frozen source: `/home/bamn/Locus`, branch `feat/security-principal`,
  commit `ec473e60f946956616200c0afe5073468fd415aa`.
- Full source regression: 1,778 passed, 1 skipped, 167 subtests passed.
- Installed wheel `fi_gateway_release-1.0.0-py3-none-any.whl`, SHA-256
  `315ef2b544e2e0b6de89f5c3fac66acd4d07b473de6fd09fca4aa40971526a6a`:
  9/9 isolated loopback smoke checks passed.
- Isolated runtime startup on port 18770 recorded the frozen commit,
  code identity `83fa2065f066e5c3d0a9e048c8203eee82904a7acbcb1ae100d32a031d5b8b8c`,
  and the production shared limits (global 24, model 8, Meta client 16).
  Liveness and the basic health probe returned 200. Distinct readiness is
  opt-in and remains disabled in the current service configuration.
- The installed launcher now targets `/home/bamn/Locus` and explicitly
  allows the intended Jev/OpenRouter shared credential identity pair.

## Active rollback (2026-11-01)

- `fi-gateway.service` now runs the immutable source snapshot from commit
  `e41b70da298f7098768b413f24343fe386ec65e8`, the parent of the launcher
  change that introduced the observed startup import cycle. It runs from
  `/home/bamn/.local/share/locus/releases/e41b70da298f7098768b413f24343fe386ec65e8`
  with the pinned `runaway_guard` 0.1.0 dependency.
- Startup on isolated port 18770 returned HTTP 200 from the health endpoint.
  The production listener is active on 127.0.0.1:18769 (PID 19770 at the time
  of that deployment; the PID changes on reboot and is not a stable identity —
  check `systemctl --user show fi-gateway.service -p MainPID` immediately
  before acting) and its
  health endpoint returned `ok`. No live provider request was sent.
- Deployment evidence is recorded in the release directory's
  `deployment_receipt.json`. The runtime startup log reported commit and
  release ID as `unknown` because the immutable snapshot has no Git metadata;
  the receipt maps its source and artifact IDs to the exact Git commit above.
- This is a recovery rollback, not a newly full-suite-qualified release.

## Release identity for staged candidates (2026-11-02)

The `unknown` identity in the rollback receipt above was not a cosmetic
issue: the deployment plan's cutover gate requires a startup receipt that
carries the expected source identity and release ID, so an unstaged
immutable release could never satisfy the gate it is required to pass.

`ops/stage_release.py` now stages a candidate and writes
`release_manifest.json` into the release directory, pinning the source
commit, release ID, code identity and the qualified artifact digests.
`ops/launch_locus.py` reads that manifest at startup and publishes the
identity, so the running receipt reports the qualified artifact. An
explicit `LOCUS_BUILD_COMMIT` / `LOCUS_RELEASE_ID` in the unit environment
still overrides the manifest.

The manifest's identity is not trusted on its own. `ops/launch_locus.py`
compares the manifest's `code_identity` against the identity computed
from the source that is actually running. A mismatch withholds the
identity, so the receipt reports `unknown` and the cutover gate fails
closed rather than certifying a release whose provenance cannot be
established. A deliberately tampered manifest was verified to produce
exactly that outcome.

Verified on an isolated staged release (separate port, separate state,
synthetic credentials, no live provider traffic): the startup receipt
reported the staged commit and release ID, and readiness returned HTTP 200
with `admission.state == "ready"` and route names as environment
identities. The live rollback release `e41b70da...` was not modified and
still reports `unknown`; only a newly staged release carries the manifest.

For an activation restart, set `LOCUS_START_PAUSED=1` in the candidate
service environment. Startup seeds the existing global admission drain before
opening the listener. Verify the startup receipt and authenticated status,
then use `locus resume` and require readiness 200 before sending inference.
This avoids relying on an in-memory drain from the old process across restart.

## Observing the live service (2026-11-02)

The live release has been serving readiness 503 with
`admission_state_unavailable` since it started, and that was noticed by
manual audit rather than by any check. `ops/probe_production_state.py`
closes that gap: it is a READ-ONLY observation probe that GETs the
liveness and readiness endpoints, compares the running release identity
against the current source, and classifies the result as `HEALTHY`,
`DEGRADED_READINESS`, `STALE_RELEASE`, `UNREACHABLE`, or `UNKNOWN`. It
exits non-zero for anything but `HEALTHY`, so it can gate a cutover.

It sends no inference traffic, mutates nothing, reads no credential
value, and bounds every network call. The running release identity is
behind the authenticated status credential; without that credential the
probe reports the identity as unavailable rather than guessing, so
staleness is never inferred from absent evidence.

Observed against the live service: `DEGRADED_READINESS` (liveness 200,
readiness 503, `admission.state` unavailable, route identities `"0"`–`"6"`),
exit 1. That is the expected state for the stale rollback release — the
current source reaches readiness 200 in isolation.

## Active release (2026-11-03)

The staged candidate has been activated and request-free qualified:

- Source commit: `f44738f5510fdb32234e9ced2533655e66d904be`.
- Release ID: `locus-f44738f5510f`.
- Release path: `/home/bamn/.local/share/locus/releases/locus-rc-e8cd61b679dc`.
- Startup receipt code identity:
  `ca04edf69d3ae77ff1d1e41c0c6c38c258b83039450a1829de8e6be4bf2b1051`.
- At final observation, PID `17915` owned the listener; systemd was active,
  `NeedDaemonReload=no`, liveness and readiness were HTTP 200, admission was
  ready for seven named controllers, and runtime publication was ready.
- Authenticated control status confirmed all routes enabled. A content-free
  audit of `/home/bamn/.local/state/locus/gateway-requests.jsonl`, filtered by
  this receipt's startup time, commit, and code identity, found 41 records:
  35 `success`, four `precommit_failed`, one disconnect, and one uncertain
  outcome. Thirty success records had upstream/downstream HTTP 200, completed
  bodies, terminal events, positive actual output usage, and no stub marker
  (29 FreeInference, one Meta). Their caller identity mode was `cooperative`
  rather than independently authenticated; outbound credential references
  and fingerprints were present, and no secret values or request/response
  contents were read. This is existing workload evidence; qualification sent
  no provider request. The five other named routes were admission-ready but
  had no completed inference record in this sample.
- `probe_production_state.py --repo <active-release-root>` returned
  `HEALTHY`; its source code identity matched the authenticated receipt and
  manifest. The default checkout probe returned `STALE_RELEASE` because this
  working tree contains operator-control/recovery fixes that are not part of
  the active release. The checkout warning is source drift, not a
  manifest/receipt mismatch or proof that the immutable release was modified.
  The scheduled checkout-based probe remains truthful and will keep reporting
  that drift until the changed source is separately qualified.
- Credential values and per-route systemd credential sources were not
  changed. Configured admission limits were not changed.

## Operator control and cutover recovery (2026-11-03)

The active release predates the operator-control and interrupted-cutover
recovery work now committed on `feat/security-principal`. That work is source
only: it is not in the active release and has not been activated.

- Operator CLI socket discovery now selects a control socket that accepts a
  connection, so a pre-migration gateway stays controllable after the
  new-style state directory exists. When a legacy socket is selected, its
  status key is read from that same legacy state directory, never from the
  other one.
- Recovery may supply an expected PID; the CLI then verifies the Unix socket
  peer PID before sending any authenticated control command and fails closed
  where the platform cannot provide peer credentials.
- `ops/deployment_recovery.py` records a credential-free deployment
  transaction (stage, previous process identity, candidate release ID,
  expected route set) and evaluates a fresh systemd plus authenticated-control
  observation. Recovery resumes a previous process only when the recorded PID,
  executable, startup receipt, exact route set, drained idle state, and
  non-shutdown state all match. Missing or contradictory evidence blocks it.
- The candidate drop-in is rendered in full and replaced atomically, so
  `ExecStart` and `LOCUS_START_PAUSED` cannot inherit a stale prior value.
- `ops/test_impact.py` groups this surface as `operator_control`. The group
  and the dashboard telemetry group pass; the dashboard browser smoke proves
  the authenticated, generation-checked settings path end to end.

The continuation below is historical evidence for the earlier
`locus-rc-20261031-2` candidate and rollback observation.

## Historical Locus candidate

The `locus-rc-20261031-2` artifact below is a frozen snapshot of the earlier
tree. Subsequent retry-safety, request-budget, provider-cap, and streaming-test
changes make it stale for deployment. Rebuild and requalify a new candidate
before any cutover; the working tree remains uncommitted and undeployed.

- Source checkout: `/home/bamn/Locus`, branch `feat/security-principal`,
  base commit `c73cb967129b05d0a012c1a17cef6d2acebae02d`.
- Frozen candidate: [`release-candidates/locus-rc-20261031-2`](../release-candidates/locus-rc-20261031-2/QUALIFICATION.md).
- The source archive SHA-256 is
  `9c034bf638f12ab8669154523230b9e720666f11556c8532f9c9ccdce579f098`.
  Two independent gateway wheel builds matched at
  `67d811cc409da5ea00cb2fc597bf3661d6f79d380b78d43dbfd15e552cee567d`.
  Two builds of the pinned `runaway_guard` dependency matched at
  `18feece8ca760c673c2b4b3338cec583853dbb1e5ddc93851784608365e6225e`.
- Candidate verification: full source suite 1,820 passed / 1 skipped / 179
  subtests; `verify/run_all.py` 11/11; installed package smoke 9/9; installed
  CLI startup receipt and clean shutdown passed. Mixed-provider 256-caller burst
  and five-minute 128-caller soak completed against loopback mocks. High-load
  p95 latency worsened and does not establish the cap as optimal; see the
  qualification record and `capacity-summary.json`.
- Recent Meta errors were gateway precommit 504s after upstream HTTP 200, not
  Meta HTTP 504s. The live request logs report source identity
  `83fa2065f066e5c3d0a9e048c8203eee82904a7acbcb1ae100d32a031d5b8b8c`; the
  candidate identity is
  `2ea8a4aebc184d1bd484911c4cd7e86572b2ea11a2db57e36c13a1ce7958ac73`.
  Candidate fixes are not active until a controlled restart. No FI staging
  request was made.
- Production request logs served the local 504 diagnosis, remain ignored and
  untracked, and were excluded from the source archive. No production service,
  credentials, state, or shared branch was changed.
  The current service remains the rollback point. Candidate activation still
  requires a separately approved, observable cutover after operator-managed
  environment review.

Do not restart production from an uncommitted tree. Freeze, commit, qualify,
then perform one controlled deployment.

## Prior candidate qualification (historical, 2026-11-02)

The following records describe an earlier source identity. They do not
qualify a later checkout or replace the promoted candidate/endurance pair
that `ops/stage_release.py` verifies.

- Qualification level at that time: `locally release-qualified-with-skips` (candidate) and
  `locally release-qualified` (endurance). All 11 candidate gates and all 3
  endurance gates passed; `missing_or_unqualified_gates: []`. The authoritative
  identity was the `source_identity` recorded in
  `.qualification/reports/latest-candidate.json` and
  `.qualification/reports/latest-endurance.json`, which carry the **same** value
  and therefore covered exactly the same source tree.
- At the start of the final-convergence task, the latest candidate and
  endurance reports had different identities (`ca20a11a…` and `65e47991…`).
  They could not be staged together. The current verdict is recorded in
  `.qualification/reports/final-delivery.md` after current evidence is
  regenerated and checked.
- One optional skip: the cross-repository SeqPass integration
  (`SEQPASS_REPO` is unset). Zero required skips. The soak results are
  **synthetic** (loopback mocks) and do not qualify live-provider latency.
- `deployment_qualified` is `false` in the reports by design: it records that
  no authorized production deployment has occurred, not that the source
  failed a gate.
- The live service still runs the **rollback** release
  `e41b70da298f7098768b413f24343fe386ec65e8` from
  `/home/bamn/.local/share/locus/releases/e41b70da298f7098768b413f24343fe386ec65e8`.
  Its readiness is 503 with `admission_state_unavailable` because that release
  predates the admission snapshot type fix; the current source reaches
  readiness 200 in isolation. The rollback remains a valid restoration point
  but is NOT a readiness-qualified release.
- Activation procedure, start-paused restart, readiness gate, evidence to
  record, and rollback steps: `ops/PRODUCTION_ACTIVATION_RUNBOOK.md`. A
  pre-restart `locus pause` is process-global and does **not** survive; the
  candidate must start with `LOCUS_START_PAUSED=1` and remain paused until its
  identity is verified.
