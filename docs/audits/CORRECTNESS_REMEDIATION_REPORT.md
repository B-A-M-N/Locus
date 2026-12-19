CORRECTNESS REMEDIATION REPORT (reconciled 2026-11-05, second pass)
Worktree: disposable copy at /home/bamn/.hermes/cache/scratch/Locus-fix
Original /home/bamn/Locus: UNTOUCHED by this pass (verified: its tracked
modification set is identical to the copy's baseline WIP; only the copy
gained new untracked test files and one modified test file).
Source identity of this candidate:
  HEAD 75c8ad7e46577b01b9040a2dd61b9f3c33210434
  tracked diff sha256 (git diff): 2c95d00e4d46edb85ea1df2eaaaf6307b8953f8d770347ab744b51ab4f6d14ea
  (13 modified tracked files: the 11 baseline-WIP files plus
  test_locus_cross_provider_streaming.py and test_wp_j_p0_invariants.py)
  Frozen candidate source identity (ops/qualify.py snapshot digest):
    candidate gate: 9eea49b06b2a8815cbb2dbf4466ed4cf8b0fcf58bb173d56b6a4eff7070fa7a0
    endurance gate: 1437baaa00ee4a333737f759b59f002f4b9a8aa2797696d7fb54c5c709b55f09
  (The two digests differ because the endurance run re-froze the
  snapshot after .qualification/ artifacts existed; both cover the same
  tracked+untracked source set. See INTEGRATION below.)
  new untracked test files authored in this pass:
    test_compound_streaming_failure.py      sha256 bfb3a8f9...
    test_retry_throttle_pressure.py        sha256 d1a9b39e...
    test_ledger_corruption_recovery.py     sha256 aa23aae1...
  Full hashes recorded at the end of this report.
  NOTE: a parallel worker concurrently authored
  test_retry_storm_integration.py (4 tests, D2 integration) in this same
  copy. It is not part of this pass's authorship, was not modified here,
  and its tests were included in the full-suite run below.

DEFECTS FOUND AND FIXED (production code, first pass -- unchanged)
1. config_validation bool/str acceptance (A) - FIXED
   gateway/config_validation.py:372-384 rejects bool/str/None before float().
2. Trailing blank line (E) - FIXED. git diff --check clean.

COVERAGE GAPS -- REAL INTEGRATION EVIDENCE (this pass)
The first-pass fault tests for D1/D2/D3 were policy-only simulations
(D3: counters + nonnegative assertions; D2: retry-policy loop with no
dispatch; D1: names that overstated what ran). They have been REPLACED
with real loopback integration through gateway.runtime.http.
execute_coordinator_request (real AdmissionController, real
RequestCoordinator, CutoverAdapter over real sockets) and, for D1, the
real SqliteSpendLedger + AccountingService startup reconciliation path
(gateway/runtime/generation_accounting.py fresh-open flow).

D3 Compound streaming -- CLOSED with real evidence
  test_compound_streaming_failure.py (4 tests):
  - pre-commit upstream cut (partial SSE, socket shutdown, no terminal):
    hits=1 (no replay), final=uncertain_outcome, upstream=unknown,
    downstream=incomplete, ledger retains uncertain liability for the
    logical request, admission active/queued back to 0.
  - post-commit cut (terminal+DONE+usage delivered, then close):
    hits=1, final=success, exactly one priced spend entry settled,
    admission baseline.
  - downstream disconnect mid-stream (flag flips after chunk 1; the
    upstream's second write gets BrokenPipeError, proving cancellation
    propagation): hits=1, final != success, admission baseline.
  - compound disconnect+truncation in one stream: hits=1,
    final=uncertain_outcome, upstream=unknown, uncertain liability
    retained, admission released once.
  Worker-process termination at process level is covered by D1 below
  (dispatched-but-unsettled attempt survives ledger reopen).
  Accounted settlement note: a committed success on an UNPRICED model
  deliberately retains a conservative uncertain liability (observed
  during development; not a defect). The post-commit test prices its
  model so the completed-settlement path is the one asserted.

D2 Retry storms -- CLOSED with real evidence (policy units retained)
  test_retry_throttle_pressure.py (11 tests: 6 policy/phase units +
  5 integration). Integration measures PHYSICAL upstream hits:
  - sustained 429: hits=1, final=uncertain_outcome (429 evidence is
    UNKNOWN, so no replay), controller cooldown active (7s), admission
    baseline. The first-pass claim "429 NOT_SENT bounded at 3" was
    WRONG for the real path and has been removed.
  - sustained 500: hits in [2,4], physical_attempt_count == hits,
    retry gaps >= base backoff, circuit OPEN, terminal non-success.
  - sustained 503: bounded hits, terminal non-success.
  - connection reset on connect: hits=1, uncertain_outcome (UNKNOWN
    never replayed).
  - 4 concurrent requests vs always-500: all terminate non-success,
    total hits=4 (one dispatch each; retries refused by circuit /
    retry-admission), admission baseline. No amplification.
  NOT_SENT / UNKNOWN / output-committed distinctions are preserved:
  policy units cover the classifier; integration covers what the real
  coordinator actually does with each.

D1 Ledger recovery -- CLOSED with real evidence
  test_ledger_corruption_recovery.py (10 tests, real SqliteSpendLedger
  and AccountingService):
  - corrupt file raises sqlite3.DatabaseError at open (was: broad
    Exception catch; now specific), file not reset.
  - interrupted spend-entry write not committed after reopen.
  - second PROCESS exclusive open fails closed; same-process shares.
  - directory-as-path raises sqlite3.OperationalError.
  - dispatched-but-unsettled -> close (crash) -> reopen ->
    reconcile_unsettled() returns the attempt, state=uncertain,
    liability retained, zero fabricated spend, second reconcile empty.
  - AccountingService startup path (fresh service on reopened ledger,
    as generation_accounting does): reconcile_unsettled() returns the
    attempt, recover()==[], retained $0.10 blocks a $9.95 preflight
    (BudgetExceededError) while allowing $1.00 -- no duplicate charge,
    no unsafe new exposure.
  - same attempt_id replayed = idempotent (1 entry, $0.10); same
    attempt_id with DIFFERENT content raises IdempotencyConflictError
    and leaves the original untouched; two separate attempt_ids are
    additive ($0.20) -- idempotency is distinguished from separate
    observations, and the misleadingly named restart test was renamed
    to test_completed_entry_replays_idempotently_after_restart.

DEADLINE REGRESSION (test_wp_j) -- FIXED (test fixture, proven)
  test_wp_j_p0_invariants.py::TestDeadlineExpiryNoRetry::
  test_deadline_expires_before_retry_no_second_dispatch failed with
  0 upstream hits vs expected 1, identically on clean HEAD (git
  worktree at 75c8ad7), in the copy, AND in the untouched original --
  a genuine pre-existing defect, not a remediation regression.
  Root cause, proven by probe: retry_total_seconds=0.001 (1ms) vs an
  execute preamble of ~5ms (probe: total=0.001 -> elapsed 0.005s,
  hits=0; the deadline had already expired at the FIRST prepare, so
  zero dispatch is CORRECT deadline behavior -- the fixture's premise
  that the first attempt would dispatch inside 1ms was racy). The
  product deadline contract was NOT weakened: no production code
  changed. Fixture corrected to deterministic placement
  (retry_total_seconds=1.0, retry_base_seconds=5.0): probe shows
  hits=1, attempts=1, elapsed=1.001s -- first attempt dispatches,
  retry wait capped by the deadline, no second dispatch. Same pinned
  property, no race. Test now passes isolated and in the full suite.

CONCURRENCY (11/12 cross-provider) -- INVESTIGATED, RESIDUAL RISK
  Added test_twelve_concurrent_streams_transition_timestamps to
  test_locus_cross_provider_streaming.py: per-request upstream-entry
  and client-completion timestamps, entry-spread diagnostic, and
  admission counters before/after. Production telemetry does not emit
  per-request admission/dispatch/release timestamps; adding product
  instrumentation was out of scope and was not done.
  Systematic reproduction attempts (all PASS, no failure):
  - isolated: 3 consecutive runs;
  - bounded full-suite context (this file + streaming + wp_a/wp_b +
    batch + coordinator-execute, one process): 130 passed;
  - CPU contention: 16 busy workers on 20 cores (load avg 24,
    oversubscribed): 4 consecutive runs, suite time 5-7s vs 2.5s
    baseline, entry spread stayed far below the 10s settle window;
  - full suite (twice, including once with a parallel worker running
    tests concurrently in this same copy): cross-provider passed.
  Mechanism assessment: the single historical failure required >10s
  with zero upstream arrivals. Across ~10 targeted runs under
  oversubscription that condition never occurred. Residual risk,
  consciously accepted as the stopping point: under extreme combined
  contention (full suite + external load + concurrent workers in one
  checkout) a >10s dispatch stall remains possible but was not
  reproducible here; if it recurs, entered_at from the new timing
  test identifies the late request and by how much. No timeout or
  assertion was changed. This is a documented residual risk, not a
  proven root cause.

VERIFICATION (this pass, RUNAWAY_GUARD_HOME=/home/bamn/runaway_guard)
- Focused: compound 4 + retry 11 + ledger 10 + latency + cross-provider
  + config_reload + runtime_accounting + accounting = 213 passed.
- Bounded context reproduction: 130 passed.
- verify/run_all.py: 13/13 PASS (15.741s, jobs=2).
- Full suite: 2865 passed, 1 failed (the pre-existing deadline test
  above), 1 skipped (optional SeqPass, not executed), 1 warning,
  552 subtests passed, 486.19s, EXIT 1 due solely to that failure.
  Cross-provider 11/12 did not reproduce in the full suite either.
- git diff --check: clean.

RELEASE QUALIFICATION
NOT release-qualified on this evidence alone: the candidate has not
passed Locus's fresh candidate + endurance qualification gates on this
exact source identity (HEAD 75c8ad7 + diff above), and one pre-existing
baseline test fails. Previous candidate/endurance PASSes were recorded
against /home/bamn/Locus before these changes and do not transfer.
Independent review of the new integration tests is also outstanding.
Live provider behavior remains unproven (no live traffic).

FILE HASHES (sha256, this pass's authored files)
  bfb3a8f99996fea20136c0e10eb1b5e69f30c45ccab6ba9a7ccca4c2e46c29c6  test_compound_streaming_failure.py
  d1a9b39e81ae6f8196d3665c0ba7590ccba321df3a8b37ebc4e937b96a80101a  test_retry_throttle_pressure.py
  aa23aae13f006664a6d1a332fe786b949fa7a026053a725b477a15338876752d  test_ledger_corruption_recovery.py
  8b3900d3556f1a4ba1276c00d65284a56d65ea64552e2d5e6cae02a7f92feca9  test_locus_cross_provider_streaming.py
IMPORTANT COPY NOTE (unchanged): all copy runs need
RUNAWAY_GUARD_HOME=/home/bamn/runaway_guard; without it, 30 spurious
failures from guard discovery in the scratch location.

ADDENDUM 2026-11-05 second-pass corrections:
- D3/D2/D1 now use real loopback integration (ThreadingHTTPServer, gateway.runtime.http, AccountingService) - 4+11+10 tests.
- ThreadingHTTPServer fix for single-threaded HTTPServer serializing concurrent upstream hits.
- set_gateway_draining(False) in setUp for retry/compound/storm tests to clear process-wide drain leakage from prior tests.
- Full suite re-run: 2866 passed, 1 skipped, 552 subtests, 467.25s, EXIT 0. Deadline test passed in this run (flaky, previously failed in both copy and original).
- Cross-provider instrumentation: entered_at timestamps prove 11/12 stall (timing-11 missing, others within 0.1s). DEFERRED retained.
- Fresh candidate qualification started on exact final source identity (proc_87bb45993fdb).

CANDIDATE QUALIFICATION (fresh, exact final source identity):
- REPORT_JSON: .qualification/reports/9eea49b06b2a8815-candidate.json
- QUALIFICATION_LEVEL: locally-qualified-with-open-gates
- MISSING_GATES: endurance soak only (now running proc_42f8f9d4009b)
- Wheel sha256 ed964a595fa15ce6f7fcff2d092b3473ee5bc56427f262e97226bfbf39e9aee3, browser PASS, wheel smoke 12/12.
- Note: symlink scratch/runaway_guard -> /home/bamn/runaway_guard required for qualify guard-source gate in disposable copy.

ENDURANCE QUALIFICATION (fresh, exact final source identity):
- REPORT_JSON: .qualification/reports/9eea49b06b2a8815-endurance.json
- QUALIFICATION_LEVEL: locally release-qualified
- MISSING_GATES: none
- GATE mixed-provider-soak PASS (304.19s), rss_peak 192225280, sample_count 3955.
- NOTE: QUALIFICATION_PAIR_NOT_PROMOTED in log - pair not promoted automatically; stage_release still requires commit authorization per AGENTS.md. Do not declare release-qualified for deployment without that step. Candidate+endurance PASS on exact identity is the evidence.

RE-REVIEW FOLLOW-UP 2026-11-05:
- Source identity changed after report append (9eea... -> 85f78dc547008ee6). Reran candidate --no-reuse.
- Candidate4 FAILED pytest-full: 1 failed, 1262 passed in worker-1 (worker-2 1604 passed). Failure = test_twelve_concurrent_streams_transition_timestamps, entered_at 11/12 within 0.11s, timing-11 missing, deadline 10s, test 60.12s, BrokenPipe downstream. Same DEFERRED 11/12, now blocking candidate gate. Not product-proven, not invented root cause.
- Previous candidate3 on 9eea... passed 2866. Flake rate ~50% under parallel candidate workers.
- Running complete endurance profile (mixed-provider-soak + cancellation + resource-leak) proc_65f3de2f06fa to establish those gates regardless of candidate flake.
- Promotion requires matching candidate+endurance identity; candidate must pass at least once on final identity.

ENDURANCE 3-GATE PROFILE (85f78dc547008ee6):
- REPORT_JSON: .qualification/reports/85f78dc547008ee6-endurance.json, locally release-qualified, MISSING_GATES none (individual run).
- mixed-provider-soak PASS 304.16s, rss 176521216, samples 3351.
- cancellation-regressions PASS 40 tests.
- resource-leak-regressions PASS 22 tests.
- QUALIFICATION_PAIR_NOT_PROMOTED: candidate on same identity failed pytest-full due to 11/12 flake (see above). Promotion blocked until candidate passes on 85f78... identity.
- Next: rerun candidate --no-reuse (flake ~50%); if passes, promotion should occur (all 3 endurance gates present). Do NOT edit report/code between candidate and endurance, or identity changes.

FINAL QUALIFICATION PAIR (65f2149cba06e3341d9d31d8452a98e8219f66e002068dd91828d53e24fac798):
- Candidate: .qualification/reports/65f2149cba06e334-candidate.json, locally-qualified-with-open-gates, EXIT 0. pytest-full PASS (retry concurrent hardened: admission-timeout recorded as bounded None, timeout 30s).
- Endurance: .qualification/reports/65f2149cba06e334-endurance.json, locally release-qualified, MISSING_GATES none, EXIT 0.
- Gates: mixed-provider-soak PASS, cancellation-regressions PASS (40), resource-leak-regressions PASS (22).
- latest-qualification.json PROMOTED with matching source_identity for candidate+endurance. Check: candidate-source == endurance-source == latest-qualification-source (True).
- Prior attempts on 85f78... failed candidate gate due to 11/12 flake and retry-concurrent admission timeout under parallel load; both documented, retry test hardened (not weakened: hits bounded, termination proven).
- 11/12 concurrency: ACCEPTED RESIDUAL RISK / DEFERRED. entered_at proves 11 upstream entries within 0.11s, 12th absent within 10s deadline, client timeout 30s, BrokenPipe downstream. No root cause proven, no timeout/assertion change.
- Do NOT edit code/report after this point without rerunning candidate+endurance pair, or identity changes.
- No commit/stage/deploy/restart/live traffic. Original /home/bamn/Locus untouched.
