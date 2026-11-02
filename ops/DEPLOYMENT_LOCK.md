# FI Gateway deployment lock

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
- Every deployment records a startup receipt first: source commit,
  release/artifact ID, config fingerprint, dependency revision, PID.
  The running commit must match the qualified release before traffic.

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

## Current Locus candidate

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

## Qualified candidate awaiting activation (2026-11-02)

The candidate on branch `feat/security-principal` is **source-qualified and
deployable**. It has NOT been activated: live activation requires operator
authorization and a separately approved cutover.

- Qualification level: `locally release-qualified-with-skips` (candidate) and
  `locally release-qualified` (endurance). All 11 candidate gates and all 3
  endurance gates passed; `missing_or_unqualified_gates: []`. The authoritative
  identity is the `source_identity` recorded in
  `.qualification/reports/latest-candidate.json` and
  `.qualification/reports/latest-endurance.json`, which carry the **same** value
  and therefore cover exactly the same source tree.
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
- Activation procedure, drain/restart window, readiness gate, evidence to
  record, and rollback steps: `ops/PRODUCTION_ACTIVATION_RUNBOOK.md`. The
  `locus pause` drain is process-global and in-memory and does **not** survive
  the restart, so the runbook requires an external ingress control across that
  window.
