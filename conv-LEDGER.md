# Convergence ledger — production qualification campaign

Integration authority: lead (this session). Integration branch:
`feat/security-principal` in `/home/bamn/Locus`. Base commit for all
work packages: `9f2dfde` (clean tree).

## Baseline (verified by lead, 2026-11-02)

- Source: `9f2dfde`, working tree clean.
- Live service: `fi-gateway.service`, PID 19770, listener `127.0.0.1:18769`,
  running immutable release `e41b70da298f7098768b413f24343fe386ec65e8`
  (87 commits behind HEAD). Liveness 200 healthy. Readiness 503 with
  `admission_state_unavailable` and numeric routes `"0".."6"`.
- Readiness root cause (`MappingProxyType` mis-read as a non-`dict` in
  `gateway/observability/health.py`) is FIXED at HEAD; the live service still
  runs the pre-fix build. Live activation requires operator authorization.
- `ops/qualify.py --profile fast` on HEAD: PASS, 159 targeted tests,
  security-invariants PASS, `MISSING_GATES: none`.
- Prior qualification record (ledger `### 2026-11-02 final qualification`):
  2470 collected / 2469 passed / 1 optional skip, 12 gates PASS, endurance
  PASS at base `4ffd20d`; `480f342` reconciled the remaining tree.

## Work packages and exclusive worktree ownership

| ID | Scope | Worktree | Branch | Base | Status |
|---|---|---|---|---|---|
| WP-A | Identity, credentials, configuration | `/home/bamn/locus-wt/conv-A-identity` | `conv/A-identity` | `9f2dfde` | integrated (`67620f2`) |
| WP-B | Admission, execution, accounting | `/home/bamn/locus-wt/conv-B-admission` | `conv/B-admission` | `9f2dfde` | integrated (`a65fddf`) |
| WP-C | Streaming, transport, provider adapters | `/home/bamn/locus-wt/conv-C-streaming` | `conv/C-streaming` | `9f2dfde` | integrated (`9e2c926`) |
| WP-D | Operational readiness and release | lead-owned (integration checkout) | `feat/security-principal` | `9f2dfde` | integrated (`cb79a90`, `bf71e65`, `16aa44f`, `01889e2`) |

WP-D was executed by the lead in the integration checkout because it owns
`ops/**` and the deployment contracts, which are the artifacts the release
procedure itself depends on. No two agents were given the same path.

The delegation harness additionally created its own per-agent git worktrees
under `.worktrees/` (gitignored). Worker A and Worker B moved into the
registered `conv-*` worktrees; Worker C was steered there after it initially
used the harness worktree. Every worker verified its own absolute git root
and branch before mutating, and the lead confirmed each commit's provenance
from the worktree before integrating.

## Exclusive file scope per package

### WP-A — identity / credentials / configuration

Writable (exclusive to WP-A):

- `gateway/security/**`
- `gateway/credentials/**`
- `gateway/config.py`, `gateway/config_clients.py`, `gateway/config_env.py`,
  `gateway/config_file.py`, `gateway/config_generation.py`,
  `gateway/config_routes.py`, `gateway/config_validation.py`
- `gateway/environment.py`
- `gateway/dashboard_auth.py`
- new tests: `test_conv_a_*.py` only

Read-only (may inspect, must not edit): everything else.

### WP-B — admission / execution / accounting

Writable (exclusive to WP-B):

- `gateway/admission*.py`
- `gateway/accounting/**`
- `gateway/lifecycle*.py`, `gateway/retries.py`, `gateway/usage.py`
- `gateway/runtime/coordinator*.py`
- `gateway/runtime/http_budget.py`, `gateway/runtime/http_accounting.py`
- new tests: `test_conv_b_*.py` only

### WP-C — streaming / transport / provider adapters

Writable (exclusive to WP-C):

- `gateway/providers/**`
- `gateway/router/**`
- `gateway/streaming*.py`, `gateway/transport*.py`
- `gateway/runtime/http.py`, `gateway/runtime/http_*.py` EXCEPT
  `gateway/runtime/http_budget.py` and `gateway/runtime/http_accounting.py`
  (those belong to WP-B)
- new tests: `test_conv_c_*.py` only

### WP-D — operational readiness and release (lead-owned for now)

- `gateway/observability/**`, `gateway/dashboard*.py`,
  `gateway/runtime/handler_control.py`, `gateway/runtime/publication.py`,
  `gateway/runtime/reload.py`, `gateway/runtime/server.py`,
  `gateway/runtime/operator_*.py`, `gateway/runtime/startup.py`,
  `gateway/runtime/entrypoint.py`, `gateway/runtime/composition*.py`,
  `gateway/runtime/generation_*.py`, `gateway/runtime/cli.py`,
  `gateway/runtime/serve.py`, `gateway/runtime/deployment_identity.py`,
  `gateway/runtime/handler_*.py`, `gateway/runtime/proxy_*.py`,
  `gateway/runtime/schema.py`, `gateway/runtime/application.py`,
  `gateway/runtime/context.py`, `gateway/runtime/deployment_identity.py`,
  `ops/**`, `fi_gateway.py`, `pyproject.toml`, `verify/**`

## Rules

1. One agent per worktree. A worker that detects it is not in its assigned
   worktree MUST stop and report.
2. A worker never edits a path outside its exclusive scope. A needed change
   elsewhere is reported as an integration requirement, not applied.
3. Workers commit locally on their own branch. They never merge to
   `feat/security-principal` and never touch `/home/bamn/Locus` directly.
4. No live provider traffic, no service restart, no production credential
   access, no push, no reset/delete of existing worktrees, branches or
   stashes.
5. Test load is limited to focused groups and declared impact groups. The
   lead runs the single full suite and endurance profile once, at the end,
   against a frozen source identity.

## Findings and dispositions

| # | Finding | Package | Disposition |
|---|---|---|---|
| F-1 | A `shared_budget.release()` fault raised during TERMINAL settlement rolled the local counters back but left the gateway-wide slot charged, with its only handle on the holder the caller then dropped. No drain could reclaim it: a permanent concurrency-slot leak. | WP-B | **FIXED** (`a65fddf`). The fix reuses the controller's EXISTING stranded-reservation stash — a reachable owner holding no capacity accounting — so the next admission drain or an explicit reconcile re-releases the slot exactly once through the budget's own `_released` guard. No new policy owner; the fail-closed propagation contract is unchanged. Regression: `test_conv_b_settlement_stranded.py`. |
| F-2 | The passthrough adapter's `interpret_stream` used its own SSE boundary scan, which did not recognize all SSE line terminators, so a CRLF-framed `[DONE]` did not complete the stream. | WP-C | **FIXED** (`9e2c926`). It now uses the shared SSE boundary owner `gateway/streaming_sse.py::_find_sse_boundary` — the single framing authority — rather than a second scan. |
| F-3 | A heartbeat-only SSE keepalive on the passthrough route was classified as a complete result. | WP-C | **FIXED** (`9e2c926`). A keepalive is not an inference result; it is now incomplete, never success. Raw non-SSE bodies still complete on a clean EOF. |
| F-4 | The incremental legacy verdict scan disagreed with the whole-byte oracle at EOF. | WP-C | **FIXED** (`9e2c926`). The incremental scan now uses the shared boundary rule and gains an EOF flush, so it agrees with the oracle exactly. |
| F-5 | Caller authentication, principal scopes, provider/account binding, key lifecycle, effective configuration and operator authorization. | WP-A | **VERIFIED NON-ISSUE.** The worker probed stale promotion, revoked/quarantined/expired binding, secret-free identity snapshots, 401/403 before body read, and secret-free error text: all were already enforced. It added 10 negative-case regressions (`test_conv_a_identity_negatives.py`) to lock those properties so a later change cannot silently reopen them. Zero source edits. |
| F-6 | An immutable release snapshot has no Git metadata, so the gateway resolved its commit as `unknown` and its release ID as `unknown`. The deployment plan's own cutover gate requires the receipt to carry the expected source identity and release ID, so a staged candidate could never satisfy the gate it is required to pass. | WP-D | **FIXED** (`cb79a90`). `ops/stage_release.py` stages an immutable release and writes `release_manifest.json`; `ops/launch_locus.py` publishes that identity at startup. |
| F-7 | A `release_manifest.json` is a plain file, so it could claim a commit that does not describe the running code. The launcher published that claim unchecked. | WP-D, reviewer-confirmed (P2) | **FIXED** (`289e117`). The launcher compares the manifest's recorded code identity against the identity computed from the running source; on a mismatch (or a missing recorded identity) it withholds the identity and reports it. Withholding is fail-closed: the receipt reports `unknown` and the cutover gate fails loudly. |
| F-8 | The browser-smoke gate imported `gateway` from `sys.path`. An unrelated installed distribution can claim that name, so the gate either died with a confusing ImportError or could exercise the wrong package and report a pass. | WP-D | **FIXED** (`01889e2`). The gate prefers an already-importable Locus gateway (the installed wheel, or the snapshot on `PYTHONPATH`) and falls back to its own tree only when nothing else provides Locus's submodules. |
| F-9 | `ops/test_impact.py` only PRINTS each group's pytest command; it does not execute it. `--check` validates that the manifest paths exist, so a printed command is not evidence that a suite passed. | WP-D | **FIXED** (`289e117`, `ops/run_impact_groups.py`). A new runner executes each declared group's command and reports the real counts. |
| F-10 | A text-free terminal (`response.completed` with an empty `output` array and no usage block) carries no text of its own — the answer was already delivered in earlier delta frames. The legacy event-only no-progress rule asks "does THIS frame carry output text or usage?", which is always "no" for such a terminal, so it withheld a COMPLETE and genuine stream and the gateway answered 502 instead of relaying it. | Lead (found by the independent reviewer) | **FIXED** (`08e5927`). The attempt's incremental evidence positively records genuine output (answer text or tool calls); when it does, the accumulation is authoritative and the event-only fallback must not re-withhold the terminal. The stub judgment still runs FIRST: a confirmed stub phrase still withholds, a suspected one still releases with telemetry, and a terminal with NO preceding output still withholds (fail closed). |
| F-11 | The live service's readiness 503 (numeric admission routes `"0".."6"`). | Lead | **FIXED in source, not deployed.** Root cause was a `MappingProxyType` admission map mis-read as a non-`dict`, so route names were reported as integer indices. Fixed at HEAD; the live instance still runs the pre-fix release `e41b70da` and needs an authorized deployment. |
| F-12 | The operator control plane (drain/resume) had never been exercised against a real gateway process. | WP-D | **VERIFIED by construction.** `ops/probe_operator_control_plane.py` starts a real gateway on a separate port with separate state and synthetic credentials, then drives `locus status` / `pause` / `resume` over the authenticated local control socket: all three exit 0. |
| F-13 | The `packaging` impact group installed only the gateway wheel, but its own installed-wheel smoke asserts the PINNED `runaway_guard` distribution is present AND active. The group therefore failed `pinned-runaway-guard-installed` for an environment reason (no guard in the venv), not a packaging defect. | WP-D | **FIXED** (`c33fb7a`). The group now builds the guard wheel from the PINNED commit with `--require-commit` (which fails closed on a mismatched pin) and installs it alongside the gateway wheel. Reproduced identically at the pre-campaign base commit `9f2dfde`, so it was a pre-existing manifest defect, not a regression. The group now passes 12/12 smoke checks. |
| F-14 | The credential receiver socket refuses to bind under a parent whose ownership or mode is untrusted — a group- or world-writable ancestor lets another principal replace the socket path between the trust check and the bind. The rule is correct and was NOT weakened. But on this host the ambient `TMPDIR` sits under group-writable (0775) directories, so 18 socket tests failed with "credential receiver socket parent is not trusted" — an environment condition, not a product defect. The identical failures reproduce at the pre-campaign base commit `9f2dfde`, and all 18 pass with a trusted `TMPDIR`. | WP-D | **FIXED in the harness** (`b5efc0b`). The qualification harness and the impact-group runner now create a private 0700 temp root under `/tmp` (sticky and root-owned, so every ancestor satisfies the receiver's trust rule) and point `TMPDIR` at it. Verified: the three previously failing modules go from 18 failures to **57 passed / 1 skipped**. The security rule itself is unchanged. |
| F-15 | The immutable-release precondition in the WP-D regression depended on no ancestor of the temporary tree being a Git repository. The checkout that CONTAINS the test file is itself a repository, so the ambient discovery found the checkout's commit and the precondition failed under the qualification harness's frozen-snapshot context. | WP-D | **FIXED** (`5e84878`). The test points `GIT_DIR` at a path that cannot exist, so the resolution fails for the immutable-release reason alone rather than by accident of the filesystem layout. The product behaviour under test is unchanged. Verified in the harness's exact frozen-snapshot context (isolated git metadata with a synthetic commit): 10 passed. |

### Dispositions that are explicitly NOT fixes

- **The precommit stub protection was not weakened.** The 91-test precommit
  group stays green, and the new regression pins that a confirmed stub
  phrase in the accumulation still withholds while a suspected one still
  releases with telemetry.
- **No limit was weakened and no replay was added.** The stranded-slot fix
  only makes an existing reclaim path reachable.
- **The live service was not touched.** No restart, no configuration
  change, no live provider traffic, no push.

