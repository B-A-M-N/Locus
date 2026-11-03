# Locus — production convergence: final report

**Historical report for an earlier qualification campaign. It is not a current
source-qualification verdict.** The current delivery report is
`.qualification/reports/final-delivery.md` and is written only after the
candidate/endurance pair and staged release have been reverified.

Live activation requires operator authorization and a separately approved
cutover. No production traffic was sent, no credential was changed, no
systemd unit or drop-in was edited, and nothing was pushed.

---

## 1. Delivered source

| Item | Value |
|---|---|
| Repository | `/home/bamn/Locus` |
| Branch | `feat/security-principal` |
| Campaign base | `9f2dfde` |
| Qualification identity | the `source_identity` recorded in `.qualification/reports/latest-candidate.json` and `latest-endurance.json` — **the same value in both** |

The identity is deliberately not written into this document: it is a
SHA-256 over every tracked file in the tree, so recording it here would
change it. The two report files are the authority, and their agreement is
the proof that candidate and endurance cover exactly one source tree.

## 2. Qualification evidence

| Profile | Gates | Result |
|---|---|---|
| `candidate` | 12 | **ALL PASS**, every gate executed fresh (none reused). `pytest-full`: 2,560 passed, 0 failed, 0 timed out, 1 optional skip, 0 required skips. `missing_or_unqualified_gates: []`. Level `locally release-qualified-with-skips`. |
| `endurance` | 3 | **ALL PASS**, executed fresh. `mixed-provider-soak` (305 s, loopback mocks), `cancellation-regressions`, `resource-leak-regressions`. Level `locally release-qualified`. |
| Acceptance harness | 13 | **13/13 PASS** — duplicate-authority (6 named owners, no copies), secret-redaction (41 assertions), principal, scope, outbound headers, upstream destination, upstream bytes. |
| Impact groups | 11 | ALL PASS — `admission` 71, `http_delivery` 103, `precommit` 80, `coordinator` 170, `security` 278, `routing` 384, `transport_security` 109, `dashboard_telemetry`, `packaging` 12, `qualification`, `imports`. |
| Campaign tests | 73 + 28 subtests | All pass — `test_conv_a` through `test_conv_g`. |

The one optional skip is the cross-repository SeqPass integration
(`SEQPASS_REPO` unset). The soak is **synthetic** (loopback mocks): it does
not qualify live-provider latency. `deployment_qualified` is `false` by
design — it records that no authorized deployment occurred, not that the
source failed a gate.

## 3. What was fixed

### Product defects

- **Stranded shared-capacity slot.** A fault during terminal settlement in
  `shared_budget.release()` leaked a slot. Fixed by reusing the
  controller's existing stranded-reservation stash — no second owner.
- **Metadata-only SSE reported as complete.** A stream carrying only
  `event:`/`id:`/`retry:` fell through to "raw body, clean EOF is
  complete" and was reported as a successful inference. Now classified as
  keepalive. The SSE line grammar lives in ONE place
  (`gateway/streaming_sse.py::_sse_field_names`), consumed by the
  passthrough adapter.
- **Adaptive governor grew capacity while degraded.** A hold-blocked
  contraction reopened the capacity-growth path. `degraded` is now
  separated from `contract`, and growth requires a genuinely healthy
  signal.
- **Duplicate SSE framing.** The passthrough adapter duplicated the SSE
  boundary logic; it now reuses the canonical owner.

### Certification-path defects

- **The probe could not see a tampered release.** It compared commits only,
  so a release whose *tree* was modified after staging reported `HEALTHY`.
  It now compares the commit **and** the source-tree digest.
- **The packaging group omitted the pinned guard.** It installed only the
  gateway wheel, so the smoke step failed on `runaway_guard is not active`.
- **Staged identity could describe the wrong tree.** The digest was
  computed in-process, so an already-imported `gateway` package from
  another tree poisoned it. Now computed in a subprocess.
- **Immutable releases could not satisfy their own cutover gate.** A Git
  archive has no `.git`, so startup identity was `unknown`. Releases now
  carry `release_manifest.json`; the launcher verifies it against the
  running source and **withholds** the identity on mismatch.
- **The socket path exceeded the `sun_path` limit.** The isolated control
  socket now binds `<state>/c.sock`.
- **Qualification inherited a group-writable `TMPDIR`.** 18 credential
  socket tests failed at base `9f2dfde` for this reason alone. The harness
  now uses a private 0700 temp root under sticky root-owned `/tmp`.
  **The security rule was not weakened.**

### Documentation defects

- **41 undocumented gateway settings.** The drift check scanned only raw
  `os.environ` reads, but the gateway's primary reader is `gateway_env()`.
  All 41 are now documented.
- **A fabricated default.** `LOCUS_PROVIDER_LIMITS` was documented as
  defaulting to `freeinference=96,meta_model_api=96,openrouter=64`; the
  code reads it with a default of `""`, so **no provider-specific cap is
  configured at all**. An operator sizing ceilings against that value
  would have believed three caps were active that are not. The checker now
  compares each documented default against the code's own literal default,
  which surfaced three more undocumented settings.
- **An inherited default stated as unset.** `LOCUS_COOLDOWN_MAX_SECONDS` was
  documented as "(unset)" and as "separate from `LOCUS_COOLDOWN_MAX`". The
  code reads it as `gateway_env("LOCUS_COOLDOWN_MAX_SECONDS",
  gateway_env("LOCUS_COOLDOWN_MAX", "120"))`, so unset means the parent's
  default — **120** — applies, and the setting inherits rather than being
  independent. The checker now resolves inherited defaults, which closes
  the class of the defect, not just this instance.
- **A false security claim.** The interface document said `LOCUS_BIND`
  could widen the listener. `gateway/config_validation.py:29` rejects any
  bind outside loopback before the listener opens.

## 4. Independent verification

- **Adversarial review** of `9f2dfde..15a8179` found R-1 through R-5. All
  are fixed with failing-first proof, and a **second independent reviewer**
  on a detached snapshot confirmed the fixes (R-1 CONFIRMED-FIXED; R-4
  verified against the code — the drain flag really is a module global that
  is never persisted). The lead re-derived all five verdicts independently:
  **6/6 CONFIRMED-FIXED**.
- **Two further audits** claiming three P0 "production blockers" were
  **refuted**: the reload gate the first proposes already exists
  (`gateway/runtime/composition.py:408`); the precommit grace it wants to
  reject is a module constant no operator can set; `lifecycle_v2` is
  already in the startup receipt (confirmed on the live service).
- **Every commit that reached the branch was reviewed before acceptance**,
  including three that arrived from outside this campaign.
- **Every residual the reviewers raised was checked and dispositioned**,
  not filed. The one that turned out to be a real defect
  (`LOCUS_COOLDOWN_MAX_SECONDS`) was fixed and the checker extended to
  catch the whole class. The others were confirmed against the code as
  non-issues or accepted risks; `conv-LEDGER.md` records each with its
  reasoning.

## 5. Live service — untouched

`fi-gateway.service` (user unit) runs the immutable **rollback** release
`e41b70da298f7098768b413f24343fe386ec65e8`. Liveness 200, readiness 503
(`admission_state_unavailable`, numeric routes `"0"`–`"6"`). That release
predates the admission snapshot type fix; the current source reaches
readiness 200 in isolation.

The PID changed twice during the campaign (19770 → 1492 → 1472). Both were
**host reboots** (11:12 and 14:18 CST) with systemd's automatic restart of
the same unmodified release — the release directory and drop-in mtimes are
unchanged. No agent action caused either.

`ops/probe_production_state.py` classifies the live state
`DEGRADED_READINESS` — the expected verdict for a stale rollback.

## 6. Deployment boundary

The candidate is ready to deploy. Activating it requires the operator to
follow `ops/PRODUCTION_ACTIVATION_RUNBOOK.md`:

1. Pre-cutover verification and backup.
2. Drain (`locus pause`).
3. Cutover to the staged release.
4. Readiness gate — request-free probes only.
5. Resume.
6. Rollback if the gate fails.

**Known operational caveat:** the drain is a process-global, in-memory flag.
It does **not** survive the restart, so between the restart and the resume,
admissions are open. The runbook requires the operator to close ingress at
the boundary that owns it (a different bind port, or host-level access
control) and to record which control was used. There is no "start drained"
mechanism in the gateway; adding one would be a new feature, not a release
fix.

The staged release carries a truthful identity: the manifest's
`code_identity` equals the digest computed from the source it contains, and
a tampered or absent manifest is **withheld** rather than published, so the
cutover gate cannot pass on a false identity.

## 7. What is NOT established

- **Live-provider behavior.** Every result here is from loopback mocks or a
  synthetic soak. No live inference request was sent.
- **Production deployment.** `deployment_qualified: false` — no authorized
  activation occurred.
- **The cross-repository SeqPass integration**, skipped as optional.
- **Live-provider latency and the optimal capacity ceiling.** The soak is
  synthetic.
