# FINAL CORRECTNESS AUDIT — FI Gateway `feat/security-principal`

> **Historical snapshot.** This audit describes commit `e99ef91` and its
> in-progress worktree; it is not a current correctness or deployment claim.
> The previously noted `stash@{0}` was inspected during the 2026-11-25
> consolidation review and remains preserved; its disposition is recorded in
> `TASK-LEDGER.md`.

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
| P0-01 (1–4) | `test_locus_stub_integration.py` 4 stub/fuse cases | PASS — `gateway/`-only guard verdict path; no `fi_gateway.py` additions |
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

## 10. Residual code corrections — semantic stream evidence (this slice)

Baseline: `5ea531a` (clean tree, branch `feat/security-principal`).
Product code was frozen at `095b169`; this slice unfreezes it with the
corrections below. Prior addendum (§9) remains the qualified baseline.

### Files and functions changed

- `gateway/streaming.py`
  - `StubEvidence` (NONE/SUSPECTED/CONFIRMED str levels): a substring
    match is evidence of a *possible* stub, never proof the whole
    response is a placeholder.
  - `IncrementalPhraseMatcher`: rolling-suffix streaming matcher over
    the normalized phrases. Detection state is O(longest phrase);
    the 1,000-char diagnostic cap no longer gates detection at any
    padding (999/1,000/1,001/4,096/65,536 before and after the phrase
    all match with bounded state).
  - `IncrementalStreamEvidence` (`feed_event`/`feed_held`/`classify`/
    `finish`/`reset`/`stub_evidence`/`exonerated`): attempt-scoped
    accumulator. Consumes normalized `StreamEvent`s (adapter
    interpretation reused, no parallel terminal vocabulary) or raw
    held bytes incrementally (consumed-offset framing: each byte is
    framed exactly once, the body is never re-scanned per chunk).
    Tracks text/tool-calls/reasoning/terminal/error/heartbeat
    counters separately; word-diversity sketch (512 words, phrase
    vocabulary excluded), 2 KiB diagnostic sample, 64-char quote
    context, 200k-event backstop (hold-till-terminal, never release),
    1 MiB frame bound (typed frame error, fail closed).
  - Stall watchdog measures upstream *silence*
    (`_rearm_precommit_watchdog` restarts the 1.0 s clock on every
    held chunk): a healthy stream whose first-byte-to-terminal span
    exceeds the grace (e.g. a 1.2 s genuine trickle) no longer races
    the stall into a false 504. Silence still fails closed; a
    slow-drip stub is still caught at its terminal (stub verdict) or
    at window exhaustion.
  - Quotation judgment is a running parity lexer (per-quoter
    inside/outside + bounded open-span cap with force-close), not a
    re-paired window: positional state is exact across feed
    boundaries, so window-edge misalignment is impossible. `'` only
    toggles with a non-alphanumeric neighbor (contractions never
    flip parity); a still-open span past the cap force-closes
    fail-closed. The pure function `stub_evidence_for` keeps the
    full-text span check for terminal-own text and context fallbacks.
  - `classify_terminal_guard(..., evidence=None)`: CONFIRMED →
    STUB verdict (`model_warming`, unchanged shape); SUSPECTED →
    explicit non-no-progress verdict (`suspect_reason` set, outcome
    stays LEGITIMATE via `guard_outcome_of` — the shared guard stays
    the policy authority, suspicion is telemetry, never a silent
    upgrade); NONE → None. Terminals WITH their own text keep the
    exact legacy rules.
  - `TerminalGuardVerdict.suspect_reason`: new defaulted field;
    all construction sites use keywords (verified); every consumer
    keys off `no_progress`, so SUSPECTED verdicts behave exactly
    like legacy `None` outcomes.
  - `_payload_has_tool` factored out of `_sse_has_assistant_output`
    (single tool rule shared with the evidence).
- `gateway/runtime/http.py`
  - Per-attempt `state["precommit_evidence"]` created fresh in
    `_report_headers` (attempt-local reset; fuse history untouched in
    the coordinator) with an `_evidence()` lazy fallback.
  - `_on_chunk` feeds each new chunk once, then releases ONLY on:
    tool-call evidence, or exonerated text (quoted/code-fenced match
    or substantive diversity), or best-effort matcher-clear progress.
    Two complete frames, heartbeats/metadata, lone short deltas,
    partial phrases, and grace expiry never release. Frame/evidence
    errors fail closed (`precommit_frame_too_large`,
    `precommit_upstream_error`).
  - `_classify_terminal_event` passes the attempt evidence through.
  - Settle: fixed a stale 2-tuple unpack of the 3-tuple
    `scan_precommit_window` (dead code that always raised into a
    spurious CLASSIFICATION_ERROR); EOF flush now consults the
    evidence (CONFIRMED with no scan-classified terminal withholds
    with an amended EXECUTED/UPSTREAM_OUTAGE result instead of
    flushing as success; SUSPECTED still flushes).
  - Interrupted-stream prefix flush: upstream error/truncation with
    held matcher-clear, non-partial bytes relays the genuine prefix
    with the legacy `event: error` truncation marker (200 + prefix +
    marker, outcome stays failed) — restores the exact legacy
    observable that holding short text would otherwise strand as 504.
  - Settle-flush fail-closed (`_flush_precommit_settle`): a
    redactor/header failure during the EOF commit amends the attempt
    result to typed UPSTREAM_OUTAGE (EXECUTED evidence,
    `terminal_incomplete=True`) with a published fail-closed verdict
    and a `precommit_flush_failed` latch, instead of returning False
    and letting the clean-marker branch re-commit the drained (empty)
    window as HTTP 200. Without this, held-till-EOF genuine text +
    redactor-down committed an empty 200 recorded as success
    (`test_redactor_failure_fails_closed` regression, caught by the
    full suite; pump-time redactor failures were already fail-closed
    via `_fail_gate_closed`).
- `gateway/providers/freeinference.py`: `stub_evidence_of` delegates
  to the shared classifier over FI's own phrase list (observational;
  `is_warmup_stub_text` semantics unchanged).
- `gateway/runtime/composition.py`: `_check_multiprocess_envelope`
  (+ `SUPPORTED_RESERVATION_AUTHORITIES`, currently empty) rejects
  `FI_GW_BUDGET_MODE=enforce` with `FI_GW_PROCESS_COUNT>1` unless a
  supported cross-process reservation authority is configured;
  single-process and observe-mode behavior unchanged.
- Tests: new `test_precommit_semantic_stream.py` (27 unit + 12
  gateway: split events, every-boundary splits, multibyte/escape
  splits, heartbeats, repeated deltas, metadata-then-valid, tool
  calls, stub→retry isolation, short/code quotes, padded
  after/before, two-metadata-frames hold); new
  `test_accounting_multiprocess_envelope.py` (5: single-process
  builds, multi-process rejected with/without authority, bad counts,
  observe unaffected); `test_precommit_failclosed.py` SUSPECTED
  assertion updated to the explicit-verdict contract.

### Before/after failing reproductions

- Split-phrase stub (`"The model is ..." / "...starting up"` +
  `[DONE]`): before → released live as HTTP 200 (phrase never
  matched a single frame); after → held on the partial suffix,
  STUB-withheld at the terminal → 503, no leak.
- 65,536-char padded stub: before → released past the 1000-char cap
  as 200; after → matcher fires at any offset, terminal → 503
  (or 504 on window exhaustion — never 200).
- Short quoted mention: before → suppressed as stub (503);
  after → SUSPECTED → HTTP 200 with `suspect_reason` telemetry.
- Interrupted SSE (`data: first` then connection cut): first
  regressed to 504 by the hold policy; restored via the
  interrupted-prefix flush → 200 + prefix + `event: error` marker,
  outcome stays failed (legacy parity, proven by the pre-existing
  `test_interrupted_sse_...` test).
- Settle unpack: `terminal_event, _progress = scan_precommit_window(...)`
  always raised ValueError (3-tuple) into a spurious
  CLASSIFICATION_ERROR; fixed to 3-unpack (found by reading, proven
  by the EOF-flush tests that now reach the scan).
- Settle double-commit (redactor down + held-till-EOF genuine
  stream): before → first flush raised, drained the window, returned
  False; clean-marker branch re-flushed the empty window → HTTP 200
  with empty body recorded as `success`. After → typed
  UPSTREAM_OUTAGE/EXECUTED amendment + fail-closed verdict latch;
  falls through to the 502 terminal-error branch, outcome never
  `success`.

### False-positive and false-negative regression results

- FP down: short quoted, code-fenced, long-diverse, and tool-bearing
  mentions now release (SUSPECTED with telemetry) instead of
  withholding; short *unquoted* mentions still withhold (fail-closed,
  documented: indistinguishable from a bare placeholder).
- FN down: split-across-events, split-across-reads (UTF-8/escapes),
  and padded-to-65 KiB stubs are now CONFIRMED at the terminal.
- No silent CONFIRM→release path: SUSPECTED never becomes a stub
  verdict; CONFIRMED never releases pre-commit; ceilings produce
  typed INCOMPLETE/CLASSIFICATION_ERROR, never LEGITIMATE.

### Stream buffering and latency trade-offs

- Strict mode now holds short/ordinary text until the terminal
  verdict (or exoneration: tool calls, quoted/code matches, ≥64
  distinct-word diversity, which release live). Header latency for
  small text streams becomes time-to-terminal; bodies still relay in
  full. Quoted/diverse/tool streams keep live release.
- Best-effort mode keeps matcher-clear live release (partial phrases
  still hold); post-commit stub discovery still closes with
  incomplete-delivery reporting and no status rewrite — the
  documented invariant (unlimited immediate streaming and guaranteed
  future-stub detection cannot both hold).
- Memory per attempt is bounded: ≤64 B matcher suffix + ≤2 KiB
  diagnostic sample + ≤512-word sketch + counters; framing is
  exactly-once over the gate window.

### Independent limits (recap)

Raw precommit bytes (64 KiB gate window) · SSE frame size (1 MiB,
typed error) · diagnostic text retained (2 KiB sample + 512-word
sketch + 64-char tail; never gates detection) · semantic events
examined (200k backstop → hold-till-terminal) · classification time
(stall grace → typed 504; overflow → typed 504) · total text
observed (counter only, unbounded by design).

### Remaining explicit limitations

- A stub phrase arriving only *after* genuinely exonerated text was
  already released still commits 200 first (streaming trade-off,
  now narrowed to post-exoneration arrivals; recorded accurately,
  never claimed as suppression).
- Short unquoted mentions withhold as CONFIRMED (fail-closed).
- `'`-quoting relies on the alphanumeric-neighbor rule; pathological
  contractions flanking a phrase fall back to CONFIRMED (fail-closed).
- Single-quote spans >2000 chars force-close (fail-closed).
- Multi-process enforcement still in-memory (envelope rejects
  unsupported enforce configurations at startup; §4 future work
  untouched).
- Retry-after-withhold on the fixture path needs `max_retries_small>0`
  (fixture default 0 refuses after one strike → generic 502, a
  pre-existing mapping; stub-budget exhaustion still yields the
  legacy 503).

### Final gate evidence

- Focused six + security file: **127 passed**
  (`test_precommit_semantic_stream/failclosed/gate_race/guard_errors`,
  `test_locus_stub_integration/runaway`, `test_security_integration`).
- Full pytest: **1534 passed, 1 skipped, 137 subtests, 0 failed**
  (331.68 s, `python3 -m pytest -q -p no:cacheprovider`).
- `verify/run_all.py`: **11/11 PASS** (final tree).
- Installed smoke (`ops/smoke_installed.py`, both wheels isolated
  reinstall): **9/9 PASS** — wheel sha256
  `1254072613a5a0410cac9abec627f4d7746e7d6b95a858722b57c11428f151`
  (gateway) + runaway_guard wheel per `pyproject.toml` pin.
- `test_security_integration.py::test_principal_audit_fields_are_recorded`
  hardened with the same poll-for-content log wait as the other
  suites (single flush+read raced the settle write under full-suite
  load; assertion unchanged): the only non-product file touched after
  the green full run besides this audit.
- `git diff --check`: clean (verified at commit time).
- Secret scan of the slice diff: clean (no key/secret/token material;
  test credentials are synthetic fixtures; operator keys live only in
  the deployment environment, never in the tree).

### Post-green fixes after the first full-suite pass (all re-gated above)

1. Settle double-commit on redactor failure (full-suite regression,
   `test_redactor_failure_fails_closed` 200-empty-success):
   `_flush_precommit_settle` amends typed UPSTREAM_OUTAGE +
   fail-closed verdict latch; clean-marker branch guarded.
2. Stall watchdog measured first-byte-to-terminal instead of silence
   (1.2 s genuine trickle vs 1.0 s grace → false 504 under load):
   `_rearm_precommit_watchdog` restarts the clock per held chunk.
3. `has_partial_suffix` 1-char coincidence wedge (`"hello"`→`"lo"`
   held best-effort forever; installed smoke 7 timed out):
   `MIN_PARTIAL_CHARS = 4` + word-boundary rule; boundary unit test
   updated to assert the floor (short fragments must NOT hold,
   longer ones must, full match at every boundary preserved).
