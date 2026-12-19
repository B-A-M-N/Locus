CHAOS ENGINEERING ASSESSMENT - Locus
Revision: 75c8ad7 + uncommitted diff (latency_contraction TOML, config, admission_outcomes)
Date: 2026-11-05
Environment: isolated, disposable, loopback/unit fixtures only. No production, no live provider, no shared services touched.

BASELINE
- Candidate qualification COMPLETED: pytest-full PASS_WITH_OPTIONAL_SKIPS (347.97s), wheel reproducibility PASS, installed-wheel smoke 12/12 PASS, browser-smoke PASS (71.28s). REPORT_JSON: .qualification/reports/f3c5e01912395bb7-candidate.json.
- Endurance COMPLETED: GATE mixed-provider-soak PASS (303.53s), REPORT_JSON: .qualification/reports/d83f202b55b6d77c-endurance.json, QUALIFICATION_LEVEL: locally release-qualified, MISSING_GATES: none. Endurance measurements: active_peak 12, concurrency_limit_peak 12, ceiling 12, rss_peak_bytes 166809600, sample_count 3370. Stage_release is now unblocked by qualification (still requires commit authorization per AGENTS.md immutable release process).
- Dashboard browser-smoke evidence: connected, liveness Alive, readiness Dispatchable, outcome buttons rendered, mobile nav visible, settings update applied as generation 8, failure isolation injected chart failure contained, disconnect/stale states correctly shown.
- Steady-state indicators monitored: request completion classification, admission counters, retry decisions, uncertain_outcome counts, dashboard telemetry_current, readiness.
- Baseline applicable: yes, for unit/integration boundary. Live provider behavior NOT qualified (no live traffic).

EXPERIMENT MATRIX (executed)
ID | Hypothesis | Target | Fault | Invariants | Evidence | Outcome | Recovery
C1 | Truncated 200 never success | runtime observability | truncated body | no false success | test_truncated_200 | PASS | error classified, uncertain retained
C2 | Uncertain never replayed | lifecycle_retry_policy | UNKNOWN execution outcome | no duplicate side effect | test_gateway_lifecycle -k unknown_outcome | PASS | terminates uncertain, no retry
C3 | Phase-aware errno classification | transport_outcomes.py | ECONNREFUSED at connect_tls vs request_write, ECONNRESET mid_body, gaierror | NOT_SENT only with positive proof | direct probe: connect_tls=NOT_SENT, request_write=UNKNOWN, mid_body=UNKNOWN, dns=NOT_SENT | PASS | N/A classification only
C4 | Admission release exactly-once, no leak on kill/cancel | admission_bounds, recovery_deadlock | worker termination, deadlock attempt | counters return to baseline | 17 passed (-k release/deadlock/leak) | PASS | counters restored
C5 | Governor does not inflate limit while degraded | adaptive_governor_recovery | sustained latency degradation + recovery attempt | limit never increases, noop counted | 54 passed batch incl governor | PASS | limit held, noop incremented
C6 | Invalid config candidate cannot alter active | config_file.py | TOML bool ratio, string ratio, blank model | ConfigFileError fail-closed | direct probe + test_gateway_config_reload 61 passed | PASS | active unchanged (no swap performed)
C7 | Duplicate credential ownership rejected | config_validation | same secret two clients | fail-closed, no laundering | direct probe: ValueError duplicate credential ownership | PASS | candidate rejected
C8 | Credential health persistence survives restart, missing snapshot = fresh start | credential_health_persistence | restart, missing file | no silent erase, fresh start explicit | 47 passed | PASS | state reconstructed
C9 | Quota holds atomic, no double count | input_token_quota, quota_cross_environment | concurrent/duplicate attempts | estimate vs actual, uncertain retained | 47 passed batch | PASS | holds settled
C10 | Slow consumer cancels upstream, releases stream | slow_consumer, precommit watchdog storm | downstream write timeout, storm | bounded, no hang, release | 30 passed | PASS | cancelled and released
C11 | Fairness under saturation | wp_b_admission_fairness | concurrent queue saturation | no starvation of eligible, bounded queue | 30 passed batch | PASS | queue drains
C12 | Dashboard/telemetry failure does not halt data plane; telemetry_current false when unverified | dashboard_telemetry | telemetry unavailable, log source mismatch | data plane continues, freshness separate | 54 passed batch incl dashboard -k | PASS | telemetry marked unavailable, gateway status separate
C13 | Dashboard auth: no session = 401, no credential leak | dashboard_auth | unauthenticated, stale session | fail-closed auth | 61 passed batch | PASS | rejected
C14 | Process kill of disposable child does not affect parent, no orphan authority | process lifecycle probe | SIGKILL child mid-sleep | parent alive, child reaped | direct probe: exit -9, reaped, parent-alive PASS | PASS (probe-level, not gateway worker pool) | reaped
C15 | Interrupted persistence write not committed; corrupt DB detected | sqlite ledger probe (generic) | uncommitted insert + close, garbage file | partial not masquerade, corruption detected | direct probe: rows [(1,committed)], DatabaseError file is not a database | PARTIAL (generic sqlite, gateway ledger uses sqlite but gateway-specific corrupt path not directly fault-injected) | n/a
C16 | Retry amplification bounded | lifecycle, fuse | repeated 429/5xx, uncertain | max_attempts=3, fuse=12, backoff bounded, no storm | source trace + C2/C10 tests | PARTIAL (no live storm executed, bounds verified in code+unit) | bounded retries, then terminal
C17 | Compound: latency contraction + queue saturation | governor + admission | degraded + saturated simultaneously | limit not inflated, queue bounded | C5 + C11 combined evidence | PASS (via C5+C11) | held
C18 | Compound: worker termination during partial response | coordinator, streaming | partial stream + kill | uncertain, no replay, release | C2 + C10 combined | PARTIAL (no single compound fixture, inferred from isolated) | uncertain retained

NOT EXECUTED / BLOCKED
- Live provider chaos (real DNS/TLS/429/overload against production upstream): BLOCKED - no authorization for live traffic, would consume quota and affect shared provider. Documented per AGENTS.md.
- Network partition between distributed nodes: NOT EXECUTED - Locus is single-process local gateway, no multi-node control plane to partition. Single-process authority is explicit.
- Disk exhaustion / permission failure on production accounting DB: NOT EXECUTED - unsafe on shared disk, would require isolated volume; generic sqlite result C15 is partial substitute.
- Dashboard browser chaos (kill dashboard mid-SSE): NOT EXECUTED - browser-smoke running in candidate, no isolated dashboard kill fixture.

CASCADING FAILURE ANALYSIS
- Dependency timeout -> phase-aware classification (C3) prevents false NOT_SENT, so retry policy (C2) terminates uncertain instead of replaying. Earliest containment point is transport_outcomes.py:73-79. If that regressed to errno-only, amplification would be duplicate inference + double spend. Blast radius: single logical request, but spend/quota double-count. Containment effective in current code.
- Slow consumer (C10) -> downstream write timeout cancels upstream, preventing unbounded buffer growth. If cancellation were delayed, memory would grow unboundedly - test confirms cancellation+release.
- Telemetry failure (C12) -> telemetry_current false, readiness separate from liveness, data plane continues. No cascade to execution. Good isolation.
- Credential ownership (C7) -> duplicate secret rejected at validation, before runtime. If bypassed, identity laundering cascade across clients. Containment at config load.

RECOVERY / CONVERGENCE
- Admission: counters return after release (C4), no leak observed.
- Governor: limit held, noop counted, recovery only after baseline rebuild (C5).
- Config: rejected candidate never swaps active generation (C6, gateway/AGENTS.md publication invariant).
- Persistence: missing snapshot = explicit fresh start (C8), not silent erase. Corrupt DB raises DatabaseError (C15 partial).
- Process: disposable child reaped, parent unaffected (C14). Gateway worker pool kill recovery is covered by rehabilitation tests in candidate suite, not directly fault-injected here.
- Unresolved outcomes: uncertain_outcome retained in ledger, not concealed (C1, C2).

DEFECT REGISTER
No FAIL outcomes in executed set. No new confirmed defects discovered.
Suspected / hardening (not confirmed defects):
- D1 (low): C15 gateway-specific corrupt ledger path not directly fault-injected; recovery behavior for corrupt accounting DB (fail-closed vs fresh start) should be verified with a gateway ledger fixture, not generic sqlite.
- D2 (low): C16 retry storm not executed live; bounds exist (max_attempts 3, fuse 12) but no sustained 429 storm measurement. Recommend bounded storm fixture with loopback upstream.
- D3 (info): C18 compound partial-stream+kill has no single fixture; recommend adding one integration test combining uncertain + cancellation.

SAFETY / LIVENESS / CONVERGENCE
- Safety: PASS for executed set - no false success, no duplicate side effect, no silent data loss, no unauthorized execution observed.
- Liveness: PASS under stated assumptions (dependency recovery, bounded resources) - admission drains, queue fair, retries bounded.
- Convergence: PASS for admission, governor, config, telemetry. Persistence convergence PARTIAL pending D1.

MEASUREMENTS
- Focused suites: 50 passed (latency+reload), 58 passed (dashboard), 17 passed (admission release), 54 passed (truncated+uncertain+governor+dashboard), 47 passed (persistence+quota+leases), 30 passed (slow consumer+storm+fairness), 61 passed (dashboard auth+reload+deployment recovery).
- Candidate: pytest-full 2835 tests PASS_WITH_OPTIONAL_SKIPS, wheel smoke 12/12.
- No invented thresholds; where acceptance undefined (storm, disk exhaustion) classified PARTIAL/NOT EXECUTED.

REMEDIATION / HANDOFF (prioritized)
1. D1: Add gateway ledger corrupt-file fault test (isolated temp DB, garbage bytes, assert fail-closed or explicit fresh-start, never silent erase).
2. D2: Add bounded retry storm fixture (loopback upstream 429 x N, assert total attempts <= fuse, backoff bounded, terminal outcome).
3. D3: Add compound fixture: partial stream + client disconnect + worker cancel, assert uncertain retained, admission released, no replay.
No immediate remediation required; no FAIL to fix.

REQUALIFICATION PLAN
- Rerun all C1-C18 after any remediation.
- Full suite + candidate + endurance qualify profiles.
- Stage release only after candidate+endurance PASS (both completed, locally release-qualified; commit authorization still required).
- Live provider canary only with explicit authorization, bounded, per AGENTS.md latency workflow.

CONCLUSION
System is NOT declared chaos-resistant. For the executed isolated scope, critical invariants held, containment effective, recovery/convergence verified for admission, transport classification, config, governor, telemetry, and dashboard auth. Gaps are D1-D3 and the NOT EXECUTED live/distributed/disk scenarios above.
