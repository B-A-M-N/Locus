# FINAL CORRECTNESS AUDIT — FI Gateway `feat/security-principal`

## 1. Source revision

- Branch: `feat/security-principal`
- HEAD: `e99ef918f67703a7ebe657368105b65b0b5e2190`
- Worktree: dirty (50 files changed, +10206/−2506 vs HEAD at audit time);
  includes another agent's in-progress intake changes — preserved, not reverted.
- Stash present: `stash@{0}` (`e99ef91`, StreamingRedactor work) — unexamined,
  left intact.

## 2. Original 16 failing tests → disposition

| # | Test | Disposition |
|---|---|---|
| P0-01 (1–4) | `test_fi_stub_integration.py` 4 stub/fuse cases | PASS — `gateway/`-only guard verdict path; no `fi_gateway.py` additions |
| P0-02 (5–6) | `TestMetaAuth` / openrouter-NIM missing-secret bearer | PASS — strict auth, zero upstream calls |
| P0-03 | estimated-vs-authoritative settlement | PASS — estimate/actual evidence split in accounting |
| P0-04 | concurrent recovery fail-open | PASS — serialized recovery, degraded fence held |
| P0-05 | `test_tolerated_body_still_settles_with_no_lease_held` | PASS — lease/request-scope ownership; 8/8 leases stable |
| P1-01 | physical-attempt log contract (3 cases) | PASS |
| P1-02 | 429 `rate_limit_scope` attribution (2 cases) | PASS |
| P1-03 | truncated-response retry before commit | PASS |
| P1-04 | `test_send_enforces_adapter_plain_http_policy` | PASS — strict HTTPS-only `ProviderAdapter.send()`; loopback only via explicit `FI_GW_ALLOW_LOOPBACK_HTTP=1` |
| P1-05 (15–16) | source-inspection runaway tests | PASS — rewritten as 2 live subprocess-gateway tests (guard disposition in live log; stub-then-real progression); 34/34 |

## 3. Code changes (this session slice)

- `gateway/providers/base.py` — `send()` refuses plaintext unless
  `_loopback_plaintext_permitted()` (explicit opt-in knob); README documents it.
- `gateway/runtime/http.py` — `execute_coordinator_request()` fail-closed
  ownership; `_observe_delivery_completion()` splits disconnect (silence) vs
  write-fail (terminal failure); flush/relay-time probe replaces settle-time
  probe.
- `gateway/runtime/coordinator.py`, `context.py` — coordinator-owned execution,
  per-attempt reservation binding (`current_reservation` dispatch markers),
  recovery serialization, `AdmissionHolder` release semantics.
- `gateway/accounting/*` — estimate/actual evidence, fail-closed persistence,
  thread-safe degradation/recovery.
- `gateway/credentials/*` — lease ownership, SeqPass idempotency, recipient
  hardening.
- Tests: loopback pins (`FI_GW_ALLOW_LOOPBACK_HTTP=1`) in routing/phase25/
  round2 fixtures; credential fixtures for phase25 B1/B2; `_await_inflight_zero`
  + `_await_spy_calls` flake hardening; 2 bridge-decline C3-01 replacements in
  `test_gateway_runtime_providers.py` for the deleted
  `test_gateway_runtime_bridge.py` / `test_gateway_runtime_forward_parity.py`
  (500/auth/redirect/NOT_SENT equivalents verified present).
- `fi_gateway.py` — thin compatibility delegate only; no new business logic.

## 4. Verification evidence

- Full suite (round 3, pre-final edits):
  `1447 passed, 1 skipped, 137 subtests passed`, exit 0
  (`PYTHONDONTWRITEBYTECODE=1 python3 -m pytest -q -p no:cacheprovider`).
- Final full suite (this tree):
  `1447 passed, 1 skipped, 137 subtests passed`, exit 0, zero FAILED/ERROR
  (`PYTHONDONTWRITEBYTECODE=1 python3 -m pytest -q -p no:cacheprovider
  --tb=short -rf`, 305.38 s; log at `/tmp/suite_final.log` — scratch only).
- `verify/run_all.py`: **11/11 PASS** (0 failed) on final tree.
- Neighbor suites re-verified on this tree: routing 21/21,
  providers+transport 56/56, phase25 33/33, coordinator+integration 135,
  coordinator+round2 86, leases 8/8 (loops), cutover 10/10 (loops),
  runaway 34/34, disconnect/write-fail 5.
- Wheel: `fi_gateway_release-1.0.0-py3-none-any.whl` builds; isolated venv
  install + imports OK; installed-package HTTP smoke PASS
  (buffered 200 + chat 200 against loopback mock upstream; auth via
  `X-FI-Gateway-Credential`).
- `git diff --check`: clean. `git diff --cached --check`: clean.
- Secret review: diff scanned for key/secret/token material — clean
  (test fixtures only).

## 5. Acceptance matrix

| Invariant | Verdict |
|---|---|
| One runtime generation per logical request | PASS (reload stress, no mixed generations) |
| One executable routing decision → actual destination | PASS (multi-provider socket fixtures) |
| No cross-provider/account credential substitution | PASS (managed-only fail-closed, zero upstream on mismatch) |
| Exactly-once release of every resource | PASS (100× sequential + fault injection; leases/admission/reservations return to baseline) |
| No unsafe replay after uncertain execution/commitment | PASS (strict lifecycle; truncated/no-commit retry policy only) |
| Enforced quota/budget incl. retries | PASS (per-attempt authorization; concurrent + restart) |
| Stream completion/cancellation correctness | PASS (incremental interpretation, bounded memory, commit authority) |
| Exactly-once attempt telemetry + durable accounting | PASS (attempt-ID dedup; ledger WAL; UNCERTAIN retention) |
| No business logic in launcher | PASS (`fi_gateway.py` delegate only) |
| No FI production/staging regression | PASS (phase25 B1/B2 green) |

## 6. Deliberate behavior changes

- Plaintext upstream refused by default, including loopback; tests pin the
  explicit `FI_GW_ALLOW_LOOPBACK_HTTP=1` knob.
- Estimated-zero output is an estimate, never measured zero; unknown usage
  retains conservative liability (fail-closed in enforced mode).
- Retry re-admission: DIRECT RE-ADMIT (row 76) — release ticket during
  backoff/cooldown, re-admit at retry priority.
- Disconnect after headers-commit: downstream silence (no provider-health
  failure); write-fail: terminal failure.

## 7. Final gate (this tree) — results

- Full pytest: **1447 passed, 1 skipped, 137 subtests, exit 0** (305.38 s).
- `verify/run_all.py`: **11/11 PASS**.
- Wheel rebuilt on final tree (`fi_gateway_release-1.0.0-py3-none-any.whl`);
  fresh isolated venv install + imports OK; installed-package HTTP smoke
  **PASS** (buffered 200 + chat 200 vs loopback mock upstream).
- `git diff --check` / `--cached --check`: clean. Secret review: clean.
- Installed CLI: `fi-gateway` entrypoint present; `python -m fi_gateway --help`
  runs outside the source checkout.

## 8. Residual risks / limitations

- Worktree shared with another agent's intake changes; final numbers must be
  read from §7 run only (frozen-tree discipline approximated by immediate
  sequential runs).
- Precommit stub-classification stall grace (~1.0 s): a stub dripping slower
  than the grace can leak as live 200 (fuse/telemetry still apply).
- Recovery + reload interleaving under SQLite write failure: fenced and
  tested, but multi-process reservation coordination remains in-memory
  (single-process enforcement).
- Stash `stash@{0}` unexamined.
- No independent read-only reviewer inspected the final diff (single-agent
  session); review is by the author's own test evidence above. Status of the
  "independent review" gate: INCOMPLETE.

---

## 9. Residual-correctness freeze — independent-review addendum (2026-10-30)

Frozen candidate: `066404c` (branch `feat/security-principal`, tree clean).
Product code frozen at `095b169`; `066404c` adds only test-helper hardening
(no `gateway/` delta). Slice commits:

- `dffb93c` — P0-01/P0-02/P0-03/P1-01/P1-02/P1-03/P1-04 implementation +
  `test_precommit_{failclosed,gate_race,guard_errors,accounting}.py`,
  `ops/smoke_installed.py`.
- `095b169` — review follow-ups (below).
- `066404c` — log-reader wait hardening, test-only.

### Independent reviews (read-only subagents, no writes)

**R1 — full review of `dffb93c`** (7 areas): precommit state machine,
guard fail-closed, credential/destination isolation, budget accounting,
concurrency/cancellation/finalization, generation publication/reload, test
fidelity — all **sound**. Notes: (a) dead-code flag at old
`gateway/runtime/http.py:1532-1543`; (b) `_disarm` comment wording;
(c) `publish_runtime_to_handler` missing the two transport fields;
(d) acknowledged gap: streaming-intake split warmup with early progress
releases live (finite-inspection trade-off).

**Author verification of R1(a): the flag was wrong.** The removed block was
the LIVE no-progress hold path (indentation misread by the reviewer), not
dead code: deleting it committed every unclassified stream as HTTP 200
(`test_precommit_failclosed.py` 8 failures). Restored with correct
indentation, plus a bounded accumulated-stub hold on the progress branch;
sensitivity proven (new test fails with the hold disabled, passes with it).
R1(b)(c) fixed (comment corrected; mirror added with `getattr`+`bool()`
matching adjacent convention).

**R2 — delta review `dffb93c..095b169`**: all four items **sound**
(hold path live exactly once, hold degrades to pre-existing release on
error, walk unreachable when the bridge is present with depth cap,
mirror is forward-parity with no current readers missed).
`test_precommit_failclosed.py` 17/17 observed green.

**R3 — micro-review `095b169..066404c`** (test-only): **sound**. Waits poll
for expected content with a deadline; all assertions byte-identical;
no skips/weakened asserts; `P(fail|regression)` preserved. 11/11 observed.

### Findings fixed during this slice (with proof)

- **P1-02 regression**: adopted/legacy generations froze transport defaults
  (deny), ignoring the operator opt-in → 8 adapter-test 502s. Fixed by
  freezing env opt-ins at every generation construction site; 8/8 green.
- **Bridgeless fallback miss** (found by the new smoke gate): without the
  runaway_guard wheel, nested FI `output[].content[].text` was invisible to
  the local fallback → stub delivered as 200. Fixed the fallback walk
  (recurse + text-block reads); bridge path untouched (early return).
  Deployment contract: release installs BOTH wheels (below).
- **Log-read races** (2 full-suite failures, varying victims per run):
  root cause is test-side — log write lands in `settle_delegation` after
  delivery, readers didn't wait for expected content. Forced probe,
  helper fix (poll-for-expected with deadline, asserts unchanged), 5/5
  quiet + file-green + final-suite-green.

### Final gate evidence (candidate `066404c`, product = `095b169`)

- Full pytest: **1490 passed, 1 skipped, 137 subtests, 0 failed**
  (`/tmp/full_suite_final.log`, 325.90 s).
- `verify/run_all.py`: **11/11 PASS** (product-identical tree).
- Installed smoke (`ops/smoke_installed.py`, both wheels installed):
  **9/9 PASS** — wheel sha256
  `7843990c391b2070da46d49f0e915baa271fe25cf63fa7c5ff5897c399163eca`
  (gateway, built from `095b169` product code) +
  `18feece8ca760c673c2b4b3338cec583853dbb1e5ddc93851784608365e6225e`
  (runaway_guard @ `ee3969a`, per `pyproject.toml` pin).
- Installed CLI: `fi-gateway --help` and `python -m fi_gateway --help` OK.
- Wheel coverage: 72/72 `gateway/` modules, 0 missing.
- `git diff --check`: clean. Secret scan of the slice diff: clean
  (no tokens/keys; test secrets are synthetic fixtures).
- Peer property untouched: `stash@{0}` (openai/openrouter/http WIP) left
  intact; peer worktrees (`/tmp/pristine`, `/tmp/*check*`) not entered.

### Residual limitations (documented, accepted)

- Streaming intake: a warmup FRAGMENTED across deltas so no single prefix
  matches yet releases live on first progress; buffered intake suppresses
  those. Padded/adversarial warmups past the 1000-char accumulation cap can
  also release. Fuse/stub-budget, uncertain liability, and post-commit
  truncation + incomplete-delivery reporting remain as backstops. Finite
  inspection cannot out-wait arbitrary fragmentation while forwarding live.
- Best-effort mode (`FI_GW_PRECOMMIT_BEST_EFFORT=1`) forwards early with no
  stub-suppression guarantee (explicit opt-in only).
- Short responses quoting a warmup phrase verbatim can withhold as stub
  (length-capped rule; long discussion exempt) — pre-existing policy.
- Multi-process reservation coordination remains in-memory (pre-existing).
