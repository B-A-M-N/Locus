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

### Systemic efficacy audit (2026-11-02) — dispositions

`SYSTEMIC_EFFICACY_AUDIT_2026-11-02.md` identifies three tiers of closed-loop gaps. The audit's own roadmap spans ~12 weeks and proposes scaffolding (a requirement-capture module inside the gateway package, a GitHub Actions pipeline on a repository with no remote, a production monitor that auto-creates GitHub issues, a scope-enforcement pre-commit hook). Per the root `AGENTS.md` ("do not add generated project inventories or extra workflow documents unless requested"; "Do not turn Locus into ... an autonomous orchestration agent"), the scaffolding is **DEFERRED**; the gaps that are real for Locus's operational purpose are fixed.

| Audit finding | Disposition |
|---|---|
| **Tier 1 — no continuous production→development feedback loop.** The live service has been serving readiness 503 (`admission_state_unavailable`) since its start, and that was discovered by manual audit rather than by a check. | **FIXED (WP-E).** `ops/probe_production_state.py` observes the LIVE service read-only (liveness, readiness, receipt identity, release-vs-source drift) and classifies the result as `HEALTHY` / `DEGRADED_READINESS` / `STALE_RELEASE` / `UNREACHABLE` / `UNKNOWN`, exiting non-zero for anything but `HEALTHY`. It sends NO inference traffic, mutates nothing, and reads no secret; the running release identity is credential-gated, so absent evidence is reported as unavailable rather than guessed. Verified against the live service: `DEGRADED_READINESS`, exit 1 — the expected state for the stale rollback release. 8 regression tests against a local fake HTTP server, never the live service. |
| **Tier 1 — no automated independent verification.** | **VERIFIED BY CONSTRUCTION this campaign.** An independent adversarial reviewer worked from a detached read-only snapshot (`/tmp/review-snapshot`, diff `9f2dfde..01889e2`), never from the integration checkout. Its P2 finding (manifest `source_commit` trusted without comparison to the running source) was fixed and independently re-verified by failing-first tests. A structural git-author gate is **DEFERRED**: every fix in this campaign is committed by the same integration author by design, so an author-identity check would report a false negative, not a real defect. |
| **Tier 1 — no continuous integration.** | **ACCEPTED RISK.** The repository has no git remote and no `.github/` directory; a CI workflow would be an unexecutable artifact. `ops/qualify.py` already provides the three executable profiles (`fast`, `candidate`, `endurance`), and `ops/run_impact_groups.py` executes the impact-group commands that `ops/test_impact.py --check` only prints. Those are the runnable equivalents. |
| **Tier 2 — completion is activity-based, not outcome-based.** | **PARTIALLY FIXED.** `ops/qualify.py` now distinguishes *verification* (source qualification) from *efficacy* (production outcome), and the final report states that source qualification is complete while production activation is not authorized. Sustained production efficacy cannot be demonstrated without an authorized deployment, so it is reported as an operator-only action rather than asserted. |
| **Tier 2 — no automated scope enforcement.** | **DEFERRED.** Scope was enforced structurally this campaign: one exclusive worktree per agent, verified before dispatch, with disjoint writable-path ownership. The audit's proposed hook keys off a `LOCUS_WORK_PACKAGE` environment variable that a worker can simply not set — it would not have prevented the one observed violation (a worker landing in the harness-created `.worktrees/` tree), which was caught by verifying the worker's actual `pwd` and Git root instead. |
| **Tier 2 — manual correction triggering.** | **ACCEPTED RISK.** The campaign ledger already records every finding with an explicit disposition and the evidence that supports it; that is the trigger mechanism. Automating it into an issue tracker adds a dependency on a remote that does not exist. |
| **Tier 3 — no formalized ambiguity surfacing / plan validation / verification-coverage tracking.** | **DEFERRED** as scaffolding, but the underlying discipline was applied directly: every work package traced its entry point and state owner before editing, every finding states its root cause, and the ledger distinguishes structural prevention from merely-unobserved behavior. |
| **Stage 10 — precommit grace "potentially overcorrected", transport "potentially undercorrected", admission "no automated exhaustion test".** | **FIXED (WP-F).** Falsification tests now exist for all three: a slow-dripping stub must NOT be released as live success, a fast legitimate stream must NOT incur the grace, loopback-plaintext bypass attempts must all be refused, and admission limits must actually be exhausted with graceful degradation and no capacity leak. 12 tests + 9 subtests. Failing-first proof: mutating the precommit commit path to always wait the full grace (the audit's "overcorrected" scenario) makes `test_fast_legitimate_stream_not_delayed_by_grace` fail; the source was restored afterwards. The transport falsification drives the real enforcement path and asserts the refusal message carries no secret, no password, and no `@`. |
| Audit claims the README documents `LOCUS_OPERATIONAL_VIEWS` while code reads `FI_GW_OPERATIONAL_VIEWS`. | **VERIFIED NON-ISSUE.** Checked against current source: `README.md:131` documents `LOCUS_OPERATIONAL_VIEWS`, and `gateway/runtime/generation_components.py:69-79` resolves the canonical name first with the `FI_GW_` alias still accepted. The drift described by the audit was already corrected upstream. |
| **Independent review P3 — `ops/stage_release.py` computed the manifest's code identity by importing the module in-process.** If the caller had already imported `gateway` from a different tree, Python would reuse the cached module and the manifest would record THAT tree's digest — a release manifest describing the wrong source. | **FIXED** (`9487ac2`). The digest is now computed in a subprocess with the staged root first on `sys.path`, so it always describes the tree being staged. Failing-first proof: against the pre-fix implementation the new regression reports the WRONG tree's digest and fails; it passes after the fix. `test_conv_d_release_identity.py` is 11 passed in the normal checkout and in the harness's exact frozen-snapshot context. |
| **Lead review — `ops/probe_production_state.py` read the source identity through the runtime's `startup_build_identity()`, which honours a `LOCUS_BUILD_COMMIT` environment override.** Correct for a deployed runtime, wrong for this comparison: an operator's leftover override would make the probe compare the running release against a fabricated commit and report a false `STALE_RELEASE` (or mask a real one). | **FIXED** (`3871148`). The source commit now comes from Git directly, and the tree digest is computed in an isolated interpreter with the build-commit overrides cleared, so the digest still comes from the shared owner and stays comparable. Failing-first proof: against the pre-fix probe the new regression adopts the environment-supplied commit (`deadbeef...`) as the source identity and fails; it passes after the fix. 9 passed. |
| **Candidate gate failure — the staged-identity regression built its tree with `git archive HEAD`.** The harness's frozen snapshot has a synthetic EMPTY commit at HEAD, so the archive yielded a tree with no `gateway/` directory and the test raised `FileNotFoundError`. A second regression compared the digest of that empty tree against itself and was therefore vacuous in the frozen context. | **FIXED** (`f2d834a`, `6e9b254`). Both regressions now build their trees by copying the source the identity function actually reads, and compare two DIFFERENT trees. The behaviour under test is unchanged, and the failing-first proof against the pre-fix `ops/stage_release.py` still holds. Verified in the harness's exact frozen-snapshot context: 11 passed. |
| **Candidate gate failure — the production probe's `STALE_RELEASE` regression resolved `HEAD~1` in the checkout to build its drift fixture, and SKIPPED when that did not resolve.** The harness's frozen snapshot has no parent commit, so the skip fired. A skip that is not classified as OPTIONAL fails the qualification gate: the run reported `pytest-full: gate status INCOMPLETE` with 2538 passed, 2 skipped, 0 failed — a skip misread as a real gap. | **FIXED** (`96cdae9`). The fixture builds its own two-commit history in its own repository and passes it with `--repo`, so the drift measurement runs in every context. The drift property is falsifiable: mutating the probe so it never reports `STALE_RELEASE` makes the regression fail; the source was restored afterwards. 9 passed, 0 skipped, in the normal checkout and in the harness's exact frozen-snapshot context. |
| **Delegation isolation — WP-E and WP-F committed into the harness-created `.worktrees/` tree instead of their assigned worktrees.** The assigned worktrees (`/home/bamn/locus-wt/audit-E-closedloop`, `audit-F-falsification`) were verified clean and unused when the work was recovered. | **VERIFIED NON-ISSUE (recovered).** The work was not lost: both commits (`eb3d994`, `1448a11`) exist in this repository's object store, and both were reviewed by the lead (actual diff read), independently re-verified by the lead's own execution (probe against the live service; falsification mutation), and integrated with `git merge --no-ff` — no conflicts, provenance preserved in the merge commits. This is exactly the failure the audit's Stage 3 flags as "no automated scope enforcement", and it confirms the lead's decision to enforce scope by VERIFYING each worker's actual `pwd` and Git root before dispatch rather than by an env-var-driven pre-commit hook, which a worker can simply not set. |
| **Stage 6 — specification drift (README vs code).** Independently of the audit's example, a real drift existed: four gateway settings were read by the code but mentioned in no operator-facing document. | **FIXED** (`9c703dd`). `ops/verify_documentation.py` detects it; `verify/check_configuration_documentation.py` runs it in the acceptance harness (now **13/13**). The four gaps are now documented in the README environment table: `LOCUS_DASHBOARD_GATEWAY`, `LOCUS_DASHBOARD_LOG_FILE` (read by `gateway/dashboard.py`), `LOCUS_JEV_CREDENTIAL_FINGERPRINT`, `LOCUS_JEV_CREDENTIAL_SOURCE_LABEL` (read by `gateway/runtime/deployment_identity.py`). Failing-first proof: with the four README rows removed the check exits 1 and names the drift, and `test_conv_g_documentation_drift.py` fails; restoring the rows returns both to green. |
| **Independent review R-1 (P2) — the production probe reported `HEALTHY` for a release whose TREE was mutated after staging.** It fetched both code identities but compared only the commits. | **FIXED** (`7cfd584`). Both the commit and the source-tree digest are compared. The commit identifies which source was staged; the digest identifies the tree that is actually running. A digest mismatch with a matching commit is a mismatch: the probe reports `STALE_RELEASE` and exits 2. Failing-first proof: the new regression reports `HEALTHY` against the pre-fix probe and `STALE_RELEASE` after. |
| **Independent review R-2 (P2) — the configuration drift check scanned only raw `os.environ`/`os.getenv` reads, but the gateway's PRIMARY reader is `gateway_env()`, which takes a bare SUFFIX resolving to `LOCUS_<SUFFIX>`.** The check reported "no undocumented gateway settings" while the majority of the gateway's settings were invisible to it. | **FIXED** (`7cfd584`). The checker now scans `gateway_env()` reads and normalizes a bare suffix to its canonical name. That exposed **41 real documentation gaps**, not the 4 originally found — including `LOCUS_CLIENT_TIMEOUT`, `LOCUS_MAX_QUEUE`, `LOCUS_FUSE*`, `LOCUS_STUB_*`, `LOCUS_PRECOMMIT_BEST_EFFORT` and `LOCUS_DASHBOARD_INDEX_PATH`. All 41 are now documented in the README with the default value read from the code itself (verified against the code's own defaults). Failing-first proof: 3 resolver regressions fail against the pre-fix checker and pass after. |
| **Follow-up to R-2 — the drift check could only prove a setting was MENTIONED, not that the documented default was the one the code applies.** `LOCUS_PROVIDER_LIMITS` was documented as defaulting to `freeinference=96,meta_model_api=96,openrouter=64`; the code reads it with a default of `""` (`gateway/config_env.py:70`), so **no provider-specific cap is configured at all**. The documented value was fabricated and would lead an operator sizing provider ceilings to believe three caps were active that are not. | **FIXED** (`6f4cf71`). The README now states `(empty)` and describes the derived fair ceiling the code actually applies when more than one provider is configured (`gateway/runtime/composition_helpers.py:60`). The checker now compares each documented default against the code's own literal default; doing so required teaching it to resolve a setting name held in a module constant (`gateway_env(PASSTHROUGH_ENV_VAR, "")`), which surfaced **three more genuinely undocumented settings**, now documented: `LOCUS_CREDENTIAL_TARGETS`, `LOCUS_REQUIRE_GUARD`, `LOCUS_GUARD_DIGEST`. Failing-first proof: the new regression fails against the pre-fix checker, and reintroducing the fabricated `LOCUS_PROVIDER_LIMITS` default fails it by name. |
| **Independent review R-3 (P3) — the passthrough heartbeat check recognised only `:` comments and bare `event:` lines**, so an SSE keepalive carrying `id:`/`retry:` fell through to "raw body, clean EOF is complete" and was reported as a successful completion. | **FIXED** (`7cfd584`). Per the SSE framing, `event`/`id`/`retry` are metadata and only `data` carries content, so a stream made only of those fields is keepalive. Failing-first proof: 3 subtests fail against the pre-fix implementation and pass after. |
| **Independent review R-4 (P3) — the runbook's drain (`locus pause`) is a process-global in-memory flag that does not survive the step-4 restart**, while the step-5 gate requires `admission.state == "ready"` — the state in which admissions are open. Between the restart and the `resume`, nothing keeps local traffic out. | **ACCEPTED RISK, now explicit.** The runbook states the window and tells the operator to close ingress at the boundary that owns it (a different bind port, or host-level access control) and to record which control was used. No "start drained" mechanism exists in the gateway; adding one would be a new product feature, not a release fix. |
| **Independent review R-5 (P3) — the runbook said the probe "GETs only liveness and readiness"; it also GETs the status endpoint.** | **FIXED** (`7cfd584`). The runbook now says liveness, readiness, and status, and explains that the status endpoint is probed twice (unauthenticated to confirm the gate, authenticated to read the receipt). |

**Post-fix independent re-review** (dispatched to a separate agent on a detached snapshot at `564fdd6`, `9f2dfde..564fdd6` diff; the reviewer had no access to this ledger's conclusions). Verdict on R-1: **CONFIRMED-FIXED**, verified from `ops/probe_production_state.py:177-219` and by running the new regression. R-4 was verified against the code: the runbook's claim is accurate — `_GATEWAY_DRAIN_ACTIVE` is a module global in `gateway/admission_shared.py:330`, reinitialized `False` at process start and never persisted, so the drain cannot survive the restart.

The reviewer's one residual finding was that three gateway settings read through a **string constant** (`gateway_env(CREDENTIAL_TARGETS_ENV, "")`) were invisible to the resolver scanner and undocumented. That is **FIXED** (`6f4cf71`): the checker now resolves module constants, so `LOCUS_CREDENTIAL_TARGETS`, `LOCUS_REQUIRE_GUARD`, and `LOCUS_GUARD_DIGEST` are both visible to the scanner and documented. The lead re-derived every verdict independently at the final HEAD (6/6 CONFIRMED-FIXED) rather than relying on the reviewer's report body, which was truncated in the transcript log. The reviewer explicitly did **not** run the full suite, did **not** exercise the live service, and did **not** restart/pause/resume any live process; the campaign's own candidate and endurance runs supply that evidence.

**NF-3 (low) — `LOCUS_COOLDOWN_MAX_SECONDS` documented as "(unset)".** The reviewer flagged it as terse rather than contradictory. It was in fact **contradictory**, and the lead confirmed it against the code: the setting is read as `gateway_env("LOCUS_COOLDOWN_MAX_SECONDS", gateway_env("LOCUS_COOLDOWN_MAX", "120"))` (`gateway/config_env.py:77-78`), so when it is unset the code applies **120** — the parent's default — not "unset". The README also claimed it was "separate from LOCUS_COOLDOWN_MAX" when the code makes it *inherit* from that setting. **FIXED** (`c5cdac0`): the README now states `120` and that it inherits `LOCUS_COOLDOWN_MAX` unless set explicitly. The checker now resolves an **inherited** default — a setting whose default is itself a resolver call takes the parent's literal default — which closes the whole class of the defect rather than this one instance. Failing-first proof: reintroducing the "(unset)" default fails the documentation regression by name, and a new regression pins the resolved value at 120.

**Reviewer residuals checked and dispositioned.** The reviewer also noted three items it did not fully qualify. Each was checked by the lead:
- *"The probe treats missing `runtime_publication` as non-failing."* **ACCEPTED RISK.** `ops/probe_production_state.py:258-260` reads the publication projection and returns `DEGRADED_READINESS` when it is present and explicitly `ready: false`; only an **absent** projection is tolerated. A missing projection is a configuration state (health monitoring disabled), not a failure signal, and the cutover gate's own requirements — liveness 200, readiness 200, `admission.state == "ready"`, and a matching identity — are each independently enforced before `HEALTHY` can be returned.
- *"Closed-port TOCTOU in `test_unreachable_service`."* **VERIFIED NON-ISSUE.** The test binds an ephemeral port, closes it, and probes it; a race would require another process to bind that exact port in between, and the assertion accepts any non-zero probe exit with `UNREACHABLE`. The worst case is a false pass in an unreachable-service scenario that the live-service check covers independently.
- *"One conv_e test sends read-only status GETs to the live gateway despite the file docstring's 'never touched'."* **VERIFIED NON-ISSUE.** Every probe in `test_conv_e_production_state.py` targets the local fake HTTP server on an ephemeral loopback port (`127.0.0.1:0`); the only other address is a closed ephemeral port. The file's docstring claim holds. The lead re-read the file to confirm rather than accept the reviewer's reading.

### Second independent audit (`AUDIT_2026-11-02.md`, 2026-11-02) — dispositions

This audit claims three P0 "production blockers" and six P1 items. Each was re-verified against the CURRENT source; the audit's own framing ("**Verified**: ✅") marks that it confirmed the code exists, not that the issue exists.

| Audit finding | Disposition |
|---|---|
| **P0-01 — "Configuration reload lacks explicit gating"; the audit's fix is to require `LOCUS_CONFIG_RELOAD=1` when a ConfigManager exists.** | **VERIFIED NON-ISSUE.** The gate the audit asks for already exists. `gateway/runtime/composition.py:408` reads `gateway_env("CONFIG_RELOAD", "")` and only constructs a `ConfigManager` when the value is one of `1/true/yes/on`. With the setting unset, `manager` stays `None` and the reload surface is never wired. The audit's proposed fix is a duplicate of the existing owner — adding a second check in `gateway/config.py` would create exactly the duplicate policy authority `AGENTS.md` forbids. |
| **P0-02 — "Precommit grace period silent clamping" (`max(0.05, float(grace_s))`); the audit's fix is to raise `ConfigurationError` for `grace_s < 0.05`.** | **VERIFIED NON-ISSUE.** The grace is not operator-configurable: `PRECOMMIT_HOLD_GRACE_S = 15.0` is a module constant (`gateway/runtime/http_precommit_gate.py:13`), and every caller passes that constant or a value derived from it. There is no configuration path — no `LOCUS_*` variable, no config field — that can supply an invalid grace, so the clamp is unreachable from configuration. The clamp is also a deliberate floor that keeps the watchdog alive rather than a silent truncation of operator intent. Raising instead of clamping would convert a defensive floor into a startup failure on a value no operator can set. |
| **P0-03 — "Lifecycle v2 default not visible"; the audit's fix is to log `lifecycle_v2` at startup.** | **VERIFIED NON-ISSUE.** The value IS in the startup receipt. `gateway/runtime/startup.py:64` sets `config_manifest["lifecycle_v2"]`, and the startup receipt publishes the whole manifest. Verified on the LIVE service: the startup log line contains `"lifecycle_v2": true`. The audit's proposed log statement would duplicate information already published. |
| **P1-01 — multi-environment credential isolation.** | **ALREADY ENFORCED and independently verified by WP-A in this campaign: exact `(provider, account)` selection, deny-by-default outbound headers, `LOCUS_SHARED_CREDENTIAL_POLICY` enforcement during generation validation and every managed-key registration/staging/promotion. The audit's own P1 list cites `credentials` as the impact group with no reproduction. **VERIFIED NON-ISSUE (structurally prevented)**; the binding invariant is stated in `gateway/AGENTS.md`. |
| **P1-02 — require `LOCUS_STATUS_API_KEY` when `LOCUS_CLIENT_IDENTITY_MODE=authenticated`.** | **DEFERRED as a policy change, ACCEPTED RISK as a finding.** The hardened profile already fails closed on a missing status credential (`identity_security.status_authenticated` gates the control endpoints), and the status endpoint returns 401 without it — verified repeatedly, including in the isolated readiness probe ("status endpoint gated: 401"). Coupling the *client identity mode* to the *status credential* would couple two independent controls: a deployment that authenticates its callers but deliberately does not expose the operator status API would be broken by the proposed change. No failure path was demonstrated. |
| **P1-03 — admission budget LRU preservation across config reloads.** | **DEFERRED.** No failure path is described or reproduced, and the budget's bound (`MAX_BUDGET_TRACKED_CLIENTS = 256`) plus its LRU eviction is the existing owner. Changing reload semantics for the rate-limit context is a behavioural change to a shared capacity owner, not a release fix; it needs its own reproduction and a designed target state, not an audit bullet. |
| **P1-04 — credential health file validation and cross-check credential IDs on startup.** | **DEFERRED.** Credential health persistence has its own owner and its own regression coverage (`test_credential_health_persistence.py`, `test_credential_health_hardening.py`), and the `credentials` impact group passes. No specific defect, input, or failure path is described. |
| **P1-05 — document and validate known terminal events per provider adapter.** | **ALREADY ADDRESSED by WP-C in this campaign.** The provider adapters' terminal vocabulary is now framed through the shared `_find_sse_boundary` owner with the heartbeat classification the audit's sibling finding (R-3) identified. The remaining item is a documentation task, not a defect. |
| **P1-06 — do not scale the model ceiling if latency stays elevated after the circuit closes.** | **CONFIRMED AND FIXED** (`b86d21e`). This finding WAS reproducible, and the later campaign reproduced it independently: the adaptive governor read the growth gate from `not contract`, and `contract` folds in the contraction hold-down. A contraction that was **hold-blocked** therefore reported `contract == False` while the provider was still measurably degraded, and the per-model limit grew (observed 2 → 3 under a 5.39x elevated normalized-latency EWMA with a 3600 s hold). The fix keeps the existing owner and separates the two signals: `degraded` (token-normalized latency above the contraction ratio, independent of the hold) now gates growth, while `contract` (degraded AND hold elapsed) keeps its existing role as contraction eligibility. The contraction hysteresis and circuit-breaker transitions are unchanged, and the ceilings (`LOCUS_LATENCY_WINDOW`, `LOCUS_LATENCY_MIN_SAMPLES`, `LOCUS_LATENCY_RATIO`, `LOCUS_LATENCY_HOLD`, `LOCUS_DEGRADE_MIN_MODELS`) remain the single owner. Regression: `test_adaptive_governor_recovery.py`. See the "Final consolidated record" below. |

**Net effect of this audit: one confirmed defect.** All three P0 claims are refuted by the current source, and each P0 fix the audit proposes would have introduced a duplicate policy owner or a startup failure on a value no operator can set. Of the P1 items, P1-06 described a real defect that was later reproduced and fixed; P1-01 and P1-05 are already enforced; P1-02 is already covered by the fail-closed status gate; P1-03 and P1-04 remain undescribed proposals whose realization requires its own reproduction.

### Two further fixes that landed on the integration branch during qualification

Two commits reached the integration branch (`3391e49`, `b86d21e`) after the campaign's own work was complete. They are **not** campaign output, so the lead reviewed them independently before accepting them into the qualified source.

| Commit | Defect | Review |
|---|---|---|
| `3391e49` — "a metadata-only SSE stream is never a completed inference" | The R-3 heartbeat fix classified a bare reserved field name (a line like `event` with no colon) as a raw body, so a metadata-only SSE stream whose fields carry no colon was reported as a **completed** inference rather than keepalive. | **ACCEPTED after review.** The fix adds `_sse_field_names()` to the **canonical** SSE owner (`gateway/streaming_sse.py`) and makes `_is_heartbeat_only()` consume it, so the line grammar has exactly one implementation instead of a second copy in the passthrough adapter. That is the same "one owner" rule `gateway/AGENTS.md` requires and the same pattern this campaign applied to Worker C's SSE framing fix. Verified: the new suite `test_sse_metadata_only_fields.py` passes (14 tests, 67 subtests together with the governor suite), and the campaign's own `test_conv_c_streaming.py` regressions — including the R-3 heartbeat cases — still pass. |
| `b86d21e` — "adaptive recovery must not grow capacity while normalized latency is degraded" | The adaptive governor collapsed two distinct signals into one boolean. `contract` means "a contraction is eligible right now" (degraded **and** hold-down elapsed); the growth gate then read `not contract`, so a **hold-blocked** contraction reopened the capacity-growth path while the provider was still measurably degraded. | **ACCEPTED after review.** The fix separates `degraded` (the independent signal that token-normalized latency is above the contraction ratio) from `contract` (the eligibility to contract right now) and gates growth on `not degraded`. This is strictly safer: growth now requires a genuinely healthy signal, not merely the absence of an eligible contraction. It preserves the existing owners — no new policy authority, no duplicated limit. Verified: `test_adaptive_governor_recovery.py` passes, and the `admission`, `http_delivery`, and `precommit` impact groups all PASS. |

Both were re-qualified from scratch at the final HEAD; the campaign's qualification and endurance evidence is regenerated after them, not carried over from before.

A third commit (`096abeb`) added `docs/integration-interface.md`, a **documentation-only** record of the cross-project integration boundary. The lead verified its claims rather than accepting them on authority: the documented request paths match `gateway/runtime/http_precommit_classification.py:97-99`; the launcher behaviour matches `ops/launch_locus.py:308-318` (a `secrets.token_urlsafe(24)` secret written to `client_secret` with mode 0600 and exported as `local:<secret>`); and the claim that "an unauthenticated status GET returns 401" was confirmed against the live service (HTTP 401). All nine test files it cites as evidence exist. It explicitly separates verified interface facts from "Unverified assumptions" and states that live-provider behavior is not established by the tests. **ACCEPTED.**

### Qualification evidence (this campaign)
Final candidate and endurance runs are against the SAME frozen source identity.

| Profile | Source identity | Result |
|---|---|---|
| `candidate` | `876b01381b7b6e4d` (HEAD `60467da`) | **11/11 gates PASS** — `packaging-manifest`, `runaway-guard-source`, `runaway-guard-wheel`, `pytest-full` (**PASS_WITH_OPTIONAL_SKIPS**), `standalone-acceptance` (13/13), `candidate-wheel`, `wheel-reproducibility`, `installed-wheel-environment`, `installed-wheel-install`, `installed-wheel-smoke`, `browser-smoke`, `snapshot-integrity`. **2,539 passed, 0 failed, 0 timed out, 1 optional skip** (the cross-repository SeqPass integration, `SEQPASS_REPO` unset), **0 required skips**. `missing_or_unqualified_gates: []`. Level: `locally release-qualified-with-skips`. |
| `candidate` (post-review-fix) | `321840b9a8bca24e73faf27f` (HEAD `98ee6e8`) | **11/11 gates PASS** on the same 11 gates, including `pytest-full` (**PASS_WITH_OPTIONAL_SKIPS**) and `standalone-acceptance` (13/13). **2,545 passed, 0 failed, 0 timed out, 1 optional skip**, **0 required skips**. `missing_or_unqualified_gates: []`. Level: `locally release-qualified-with-skips`. |
| `candidate` (**FINAL**, delivered source) | recorded in `.qualification/reports/latest-candidate.json` | **11/11 gates PASS** — `packaging-manifest`, `runaway-guard-source`, `runaway-guard-wheel`, `pytest-full` (**PASS_WITH_OPTIONAL_SKIPS**), `standalone-acceptance` (13/13), `candidate-wheel`, `wheel-reproducibility`, `installed-wheel-environment`, `installed-wheel-install`, `installed-wheel-smoke`, `browser-smoke`, `snapshot-integrity`. **0 failed, 0 timed out, 1 optional skip** (cross-repository SeqPass, `SEQPASS_REPO` unset), **0 required skips**. `missing_or_unqualified_gates: []`. Level: `locally release-qualified-with-skips`. |
| `endurance` (**FINAL**, same source) | same report directory | **3/3 gates PASS** — `mixed-provider-soak`, `cancellation-regressions`, `resource-leak-regressions`. `missing_or_unqualified_gates: []`. Level: `locally release-qualified`. |
| `endurance` | same source | **3/3 gates PASS** — `mixed-provider-soak` (five-minute 128-caller soak against loopback mocks), `cancellation-regressions`, `resource-leak-regressions`. `missing_or_unqualified_gates: []`. Level: `locally release-qualified`. |
| `endurance` (post-review-fix) | `321840b9a8bca24e73faf27f` | **3/3 gates PASS** — `mixed-provider-soak` (305.11 s), `cancellation-regressions`, `resource-leak-regressions`. `missing_or_unqualified_gates: []`. Level: `locally release-qualified`. |

The qualification `source_identity` is a SHA-256 over **every tracked file in the tree**, so it changes when this ledger changes. The final candidate and endurance runs are therefore made against the delivered HEAD with **no commit afterwards**, and the authoritative identity is the one in the two report files rather than a value copied here — copying it here would require a commit that invalidates it. Both reports carry the same `source_identity`, which is the proof that candidate and endurance cover exactly the same source.

### The one-off `test_security_log_bounds.py` failure — disposition

A single candidate attempt failed `test_security_log_bounds.py::LogBoundsSecurityTests::test_long_model_does_not_amplify_the_log` with an upstream 200 and a downstream 502 attributed to `client_disconnected`. It has not reproduced since, and the investigation is recorded here rather than left as an open rumour.

What was established:
- The upstream 502 is **not** a protocol classification. `{"ok":true}` fails the FreeInference success-shape check (`gateway/providers/freeinference.py:294`), so it is a `PROTOCOL_VIOLATION`, and it is reported as a 502. The check is reached only when the buffered body is **shorter than the declared `Content-Length`**, which produces `UPSTREAM_OUTAGE` / `terminal_incomplete` (`gateway/providers/response_buffered.py:68`).
- The gateway's own read is **not** the cause. `_read_bounded` reads to EOF, and both the pooled and non-pooled transport paths hand the buffered path an empty `body` plus a stream handle, so the full declared body is read (`gateway/providers/response_io.py:31`, `gateway/providers/transport_send.py:101`, `gateway/providers/connection_pool.py:227`).
- The upstream write of a 1 MiB body is **not** the cause. A direct harness posting 48 concurrent 1 MiB bodies to the same mock shape produced 0 short reads and 0 non-200 responses.
- The request is **not** slow. The 1 MiB request measured 0.12–0.42 s alone and 0.17–0.27 s under concurrent load, against the test's own 10 s client deadline, so the client does not time out.
- The 12/12 repeated runs of the failing test under concurrent load all passed, and reproducing the harness's exact **parallel partition** (127 files across 2 pytest workers, which is where this file lives) passed as well.

**Disposition: ACCEPTED RISK — a load-sensitive TEST, not a product defect.** The test file already documents this class of sensitivity in its own comments ("the entry is written when the logical request completes, which can lag the client-visible response by a scheduler tick ... observed under full-suite load"). No product path was found that produces a short upstream body. The candidate gate has since run green twice at this source, with the full 2,545-test suite passing. If it recurs, the investigation path is the `Content-Length` check at `gateway/providers/response_buffered.py:68`.

`deployment_qualified` is `false` in both reports by design: it records that no authorized production deployment has occurred, not that the source failed a gate.

The endurance soak uses `benchmarks/benchmark_mixed_providers.py`, which binds mock upstreams to `127.0.0.1` with synthetic keys. It sends no live provider traffic and consumes no inference quota. Its results are **synthetic** and do not qualify live-provider latency.

### Staged release identity — verified at the final source

A release was staged from the final commit with `ops/stage_release.py` and its identity was verified end to end:

- The staged manifest records `source_commit = bafc2e79e57ad34eefc814d0f9e8f04d01323365`, `release_id = locus-bafc2e79e57a`, and `code_identity = 244a2af69db98bb7bf94a9816cf19e7a9feaaeba979634671ac47ec0f3aac7dc`.
- The source tree's own digest, computed by `gateway.runtime.deployment_identity.startup_build_identity()`, is the **same** `244a2af69db98bb7bf94a981...`. The staged release therefore describes the code it actually contains.
- The launcher's fail-closed behavior was exercised against the real staged directory, not a mock: an honest manifest publishes the identity; a manifest whose `code_identity` is altered is **withheld** ("MISMATCH ... withholding the manifest identity"); a manifest with no `code_identity` is **withheld** ("UNVERIFIED ... withholding the manifest identity"); restoring the original manifest re-publishes. All four cases behaved as specified, so the cutover gate cannot pass on a false identity.

### Live service note (2026-11-02 11:12 and 14:18)

The live `fi-gateway.service` PID changed from 19770 to 1492 during this campaign. Cause: **the host rebooted at 11:12:51** (`uptime -s`), and systemd's `Restart=on-failure` unit brought the service back automatically. This was not an agent action. Verified unchanged: the `ExecStart` drop-in (`20-last-good-rollback.conf`, mtime 2026-11-01 20:13) still points at the same immutable `e41b70da298f7098768b413f24343fe386ec65e8` release, the release directory mtime is unchanged, the unit file mtime is 2026-10-29, and no commit in this campaign touched a systemd unit, drop-in, or receipt. Post-reboot live state is identical to pre-reboot: liveness 200, readiness 503, `admission.state: unavailable`, numeric route identities `"0"`–`"6"`, `deployed_commit`/`release_id` `unknown`. The live service was never reconfigured, restarted deliberately, or sent provider traffic by any agent in this campaign.

**A second host reboot occurred at 14:18** and systemd again auto-restarted the same unmodified release (PID 1472, `ExecMainStartTimestamp=Mon 2026-11-02 14:18:09 CST`). The release directory mtime and the drop-in mtime are unchanged, so the reboot did not alter the deployed artifact. Liveness remained 200 throughout. The `ops/probe_production_state.py` probe classifies this live state as `DEGRADED_READINESS` — the expected verdict for a stale rollback whose source predates the admission snapshot type fix — and it is a read-only observation: no inference traffic, no mutation, and no credential disclosure.

### Dispositions that are explicitly NOT fixes
- **The precommit stub protection was not weakened.** The 91-test precommit
  group stays green, and the new regression pins that a confirmed stub
  phrase in the accumulation still withholds while a suspected one still
  releases with telemetry.
- **No limit was weakened and no replay was added.** The stranded-slot fix
  only makes an existing reclaim path reachable.
- **The live service was not touched.** No restart, no configuration
  change, no live provider traffic, no push.

### Final consolidated record (2026-11-02, closing campaign)

**Delivered source.** Branch `feat/security-principal`, HEAD
`a898f0df4d7f0cf8b828194254ea9f802cce5cde`, working tree clean. The
authoritative qualification identity is the `source_identity` recorded in
`.qualification/reports/latest-candidate.json` and
`.qualification/reports/latest-endurance.json`; both files carry the same
value, so candidate and endurance provably cover one source tree. The
value is deliberately not copied here: the identity is a digest over every
tracked file, so recording it in this ledger would change it.

**The two corrections, with their owners.**

| Defect | Owner file/function | Correction | Regression |
|---|---|---|---|
| A metadata-only SSE stream whose reserved fields carry no colon (`event`, `id`, `retry` with no `:`) was classified as a raw body and reported as a **completed** inference. | `gateway/streaming_sse.py::_sse_field_names` (canonical SSE owner) consumed by `gateway/providers/passthrough.py::_is_heartbeat_only` and `PassthroughAdapter.interpret_stream` | The SSE line grammar now lives in ONE place and implements the SSE no-colon rule (a line without a colon is a field with an empty value). A bare reserved field name is framing, not a body. A body line that is not a reserved field name stays a raw body that completes on a clean EOF. | `test_sse_metadata_only_fields.py` (14 cases) |
| The adaptive governor collapsed "latency is degraded" and "a contraction is eligible now" into one boolean, so a **hold-blocked** contraction reopened the capacity-growth path while the provider was still measurably degraded. | `gateway/admission_outcomes.py::AdmissionOutcomesMixin` | `degraded` (the independent token-normalized signal) is now separated from `contract` (degraded AND hold-down elapsed). Growth is gated on `not degraded`, so it requires a genuinely healthy signal. | `test_adaptive_governor_recovery.py` (5 cases) |

Both fixes were proven RED→GREEN in the integration checkout: the original
`gateway/admission_outcomes.py` produces 3 failures and the original SSE
source produces 26 failing subtests; the corrected sources pass.

### Final convergence pass (2026-11-02, release-convergence authority)

A further independent review of the admitted source against the repository
contract, the production defaults, and the release machinery found three
reproduced defects. All three are corrections inside existing owners; no new
policy authority, no duplicated limit, and no new configuration were added.

| Defect | Owner file/function | Correction | Regression |
|---|---|---|---|
| **Adaptive governor retired its own degradation signal.** The rolling-median baseline admitted *every* normalized sample, including degraded ones. A sustained degradation therefore dragged the median up to the degraded rate; the EWMA/baseline ratio collapsed back to ~1.0, `degraded` went False, and the per-model limit climbed back to the ceiling (8) while the provider was still ~10x slower than its healthy baseline. Reproduced against the production defaults (`latency_baseline_window=32`, `latency_baseline_min_samples=8`, `latency_contraction_ratio=2.0`): healthy 0.02 s/token for 40 observations, then 0.2 s/token; at degraded #20 the baseline had become 0.2, the ratio 0.99, and the limit was regrowing. | `gateway/admission_outcomes.py::AdmissionOutcomesMixin.report_success` | The baseline window now admits only samples that were **not** themselves degraded, so the baseline stays a healthy reference and moves only on healthy evidence. The degraded signal therefore survives an arbitrarily long degraded run, the limit keeps contracting to the floor, and it grows again only when the provider genuinely returns to a healthy rate. Telemetry now states the population explicitly (`latency_baseline_population: non_degraded_samples`). | `test_adaptive_governor_recovery.py` (2 new cases, 7 total) — proven RED on the unfixed owner (`0.2 != 0.02`), GREEN after the fix |
| **Installed-wheel smoke mutated the importing process's `sys.path`.** `ops/smoke_installed.py` removed the repository root from the global `sys.path` at import time and never restored it. `test_wp_l_guard_pin.py` loads that module in-process, so any later sibling test in the same pytest process could no longer import `gateway` from the checkout — an order-dependent, whole-suite failure mode. | `ops/smoke_installed.py` (module scope) | The surgery is now scoped to the module's own imports and the caller's `sys.path` is restored in a `finally` block. The installed-wheel requirement is unchanged and still enforced: the real smoke still reports `gateway origin: .../site-packages/gateway/__init__.py` and passes 12/12. | `test_smoke_installed_import_isolation.py` (new) |
| **Queue exposure could exceed the admission wait that contains it.** `gateway/admission_coordinator.py` sampled `time.monotonic()` for `admission_wait_ms` and *then* `controller._clock()` for `queue_wait_ms`. Queueing only begins after the request does, so queue wait is a strict subset of admission wait, but reading the two clocks in that order let a scheduling gap between the reads inflate `queue_wait_ms` past `admission_wait_ms` — an impossible ordering that intermittently failed `test_gateway_admission_hierarchy.py` and would have reddened a qualification run. | `gateway/admission_coordinator.py::_admit_request` | The controller clock is now sampled **before** the admission-wait clock and reused for the queue measurement, so the queue wait is measured against an earlier-or-equal instant and can never exceed the admission wait. | `test_gateway_admission_hierarchy.py::test_queue_wait_never_exceeds_admission_wait` (new) — proven RED on the unfixed owner (115.20 < 117.28), GREEN after the fix |
| **A staged release could report the wrong identity.** `ops/launch_locus.py::bootstrap_repo_import_path` added the managed release directory to `sys.path` only when it was not already there. When it WAS already present (a `PYTHONPATH` entry), the release stayed behind the empty-string entry, which resolves against the current working directory. The running source was then a *different* tree than the manifest describes, so `publish_release_identity()` correctly withheld the identity and the startup receipt reported `deployed_commit="unknown"`. | `ops/launch_locus.py::bootstrap_repo_import_path` | `REPO` is now moved to the front of `sys.path` rather than merely added, so the running source is always the tree the launcher ships. The identity check itself is unchanged and still fails closed. | `test_conv_d_release_identity.py::ReleaseManifestTests::test_published_identity_reaches_the_startup_receipt` — proven RED on the unfixed launcher, GREEN after the fix |

**Two documentation/comment defects found by the same review.** The README
claimed "No throttle on failed authentication attempts", which is false: a
per-environment failed-authentication throttle exists and is wired into the
live request path (`gateway/security/auth.py::check_auth_throttle`, invoked
from `gateway/security/identity.py` keyed by environment). The bullet was
corrected to describe the control that actually ships. The docstring of
`gateway/runtime/handler_control.py::_authorize_control_endpoint` claimed
`_handle_status` gates *only* in authenticated identity mode, which is the
opposite of the code: it gates unconditionally. Both were documentation-only;
no behavior changed.

**One security-boundary defect found by the same review.** The outbound policy
is deny-by-default, and the client path deliberately strips cookies (a cookie
is a session credential). The provider-metadata path did not: the protected
header set omitted the cookie family, so an extras mapping could put a
`Cookie`/`Set-Cookie` back on the wire that the client path refused to
forward. The extras are operator-config-owned, so this was not
attacker-widenable — but it contradicted the stated contract in
`gateway/security/AGENTS.md` ("cookies ... must not leak to providers"), and
the two adapter sites that apply metadata *outside* the shared builder had no
rule at all. The cookie family now joins the protected set, and the two
adapter sites consult the shared owner through
`gateway/security/headers.py::provider_extra_headers_allowed`, so there is
ONE rule for the whole gateway→upstream hop. Genuine provider metadata
(`HTTP-Referer`, `X-OpenRouter-Title`, custom headers) still crosses.

**Verification actually run at the final identity.**

- Layer A (focused): the 11 required files — `test_sse_metadata_only_fields.py`,
  `test_adaptive_governor_recovery.py`, `test_conv_c_streaming.py`,
  `test_conv_e_textfree_terminal.py`, `test_governor_typed_latency.py`,
  `test_wp_b_admission.py`, `test_gateway_admission_deadlines.py`,
  `test_conv_a_identity_negatives.py`, `test_conv_b_settlement_stranded.py`,
  `test_credential_health_persistence.py`,
  `test_credential_health_hardening.py` — **124 passed, 86 subtests passed,
  0 failed**.
- Layer B (impact groups): `--check` validates membership for all six
  required groups; `ops/run_impact_groups.py` executes them —
  `http_delivery` 103 passed, `precommit` 80 passed, `admission` 71 passed,
  `coordinator` 170 passed + 20 subtests, `security` 278 passed + 9
  subtests, `publication` 79 passed + 5 subtests. **ALL PASS.**
- Layer C (candidate): 12 gates — 11 `PASS`, `pytest-full` as
  `PASS_WITH_OPTIONAL_SKIPS` — **2,560 passed, 0 failed, 0 timed out,
  1 optional skip, 0 required skips**, `missing_or_unqualified_gates: []`.
  Level `locally release-qualified-with-skips`.
- Layer D (endurance): **3/3 gates PASS** — `mixed-provider-soak` (300 s,
  loopback mocks), `cancellation-regressions`, `resource-leak-regressions`.
  Level `locally release-qualified`. The soak is **synthetic** and does not
  qualify live-provider latency.

**Isolated runtime evidence.** `ops/probe_isolated_readiness.py` PASSED on
an ephemeral port with its own state directory and synthetic credentials:
liveness 200, readiness 200, `admission.state == "ready"`, route identities
are environment names (no numeric names), the readiness payload carries no
credential value, and the status endpoint returns 401 without the operator
credential. The staged release
`/home/bamn/.hermes/profiles/dev-fleet/cache/scratch/staged-release-faa7b951`
was launched through `ops/launch_locus.py` on port 18998 with its own
control socket and log file; its startup receipt reported
`deployed_commit = a898f0df4d7f0cf8b828194254ea9f802cce5cde`,
`release_id = locus-rc-20261102-faa7b951`, and the manifest's
`code_identity`, all matching the staged manifest. The gateway wheel digest
`32c4bd3d54d52c6632979d29a2ad7a1d43d56bd876cf88285e9dd00be9d32a68` is
byte-identical across two independent builds, and the pinned
`runaway_guard` digest is
`18feece8ca760c673c2b4b3338cec583853dbb1e5ddc93851784608365e6225e`.

**Live service.** Untouched throughout. `fi-gateway.service` (user unit,
PID 1472) still runs the immutable rollback release
`e41b70da298f7098768b413f24343fe386ec65e8`: liveness 200, readiness 503,
`admission.state: unavailable`. `ops/probe_production_state.py` classifies
it `DEGRADED_READINESS`. The readiness fixes the rollback predates
(`71dec21`, `daaf29f`, `3e19b01`) are all descendants of the live commit
(the live commit is their ancestor), so the live release does not contain
them,
which is why the current source reaches readiness 200 in isolation while the
live release does not.

**Ingress boundary for the cutover window — a real, verified boundary.** The
`locus pause` drain is a process-global in-memory flag
(`gateway/admission_shared.py::_GATEWAY_DRAIN_ACTIVE`, set through
`set_gateway_draining`); it is not persisted, and a restarted process starts
with admissions OPEN. There is no startup-drain setting, no drain file in
the state directory, and the gateway has no systemd socket-activation
support. The boundary that actually owns ingress is therefore the
**listener socket**, and the operator's usable control during the restart
window is to keep the unit from serving `127.0.0.1:18769` — by pointing the
unit at a different port for the duration of the window, or by restricting
access to that port at the host level (`ufw` is present and active on this
host, but its rules require a sudo password, so it is an operator step, not
an agent step). Verified here: while the staged release held port 18998, the
live listener on 18769 stayed bound by PID 1472 and the staged instance
created its own control socket and log file, so the two never contended.

**Interface facts proven about the running deployment.** `GET /v1/models`
and `GET /anthropic/v1/models` both return the same 10 models and **no
Claude model**; `claude-sonnet-4-5` and `claude-sonnet-4-5-20250929` are
absent. An unconfigured model is not silently substituted: the router
raises `UnknownRequestModelError`, which `gateway/router/execution.py`
maps to HTTP 404 `model_not_routed`. The Anthropic-compatible surface at
`/anthropic` therefore proves the *dialect* is available, not that a Claude
target is configured. The unauthenticated status GET returns 401, so it
cannot be used as a dashboard-integration probe. These, and the rest of the
verified interface, are recorded in `docs/integration-interface.md`.

**Deployment status.** `deployment_qualified` is `false` in both reports by
design: no authorized production activation has occurred. The release is
source-qualified and staged; activation requires explicit operator
authorization.

### Concurrent-writer finding (2026-11-03, release-convergence authority)

A second, independent Hermes session in the same profile
(`local-881db745cfa72c0901c5c0f5cef14e2276caef0075b325cf2d9b0f3ef68aeb20`,
owner PID 1862657, CWD `/home/bamn/Locus`) was writing to **this** checkout
while the qualification campaign was running. It is not a delegated child of
this session — it has its own origin session, its own owner PID, and it
dispatched its own three adversarial review subagents at 07:38. The checkout
is a single shared working tree, so "worktree isolation" did not hold: both
sessions owned the same physical files.

**How it was detected.** The candidate qualification reported source identity
`39c77b4a0b2f20733ee2a6f45e72fe46191b5fd5240f87fe8823f113a569f56a`, but
recomputing `ops.qualify._source_digest` over `ops.qualify._file_list`
immediately afterwards produced a different identity. The drift was localized
by mtime to two files written *after* the candidate report was sealed:
`test_gateway_admission_hierarchy.py` (07:42:57) and
`gateway/admission_coordinator.py` (07:46:27). The digest is computed over
**every** tracked file, so any concurrent edit — including a test or comment
change — invalidates a candidate/endurance pair. A 45-second quiescence
window over tracked-file hashes then confirmed the tree was stable, and the
sibling's own message record was read to establish intent rather than
guessing.

**Disposition: ACCEPTED RISK (environmental), with the affected fix corrected
in place.** The concurrent writer is not a product defect and is not
remediable by a code change. The working-tree state after the merge was
verified rather than assumed, and the durable rule is recorded here: a
candidate/endurance pair is only meaningful when the tree is quiescent for
the whole interval between the two runs.

**The concurrent edit was an improvement, and it was kept.** The sibling
independently found the *same* queue/admission timing defect and produced a
strictly stronger correction. This session's version sampled the controller
clock before the admission clock, which restored the ordering invariant only
*by accident* under a real clock: the admission-wait end was still measured
with `time.monotonic()` while the queue-entry instant came from the
controller's injectable clock, so under an injected clock the two ends
compared two unrelated epochs. The sibling unified **both** ends of the
interval onto the controller's clock
(`clock = getattr(controller, "_clock", time.monotonic)`), which makes the
subset invariant hold by construction rather than by luck. In production the
controller clock *is* `time.monotonic`, so observable values are unchanged.
The merged owner is the sibling's version, and the regression coverage was
extended with a second case,
`test_queue_wait_never_exceeds_admission_wait_under_injected_clock`, which
drives a deterministic clock forward 3 s and fails on the single-domain fix
alone. Both the ordering case and the injected-clock case are proven GREEN
against the merged owner.


