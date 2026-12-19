# Handoff — Locus adversarial failure-engineering pass (2026-10-31)

> **Historical handoff.** For later repository, implementation, and
> qualification status, consult the current entries in `TASK-LEDGER.md`.
> This session's branch, dirty-tree, test, and runtime claims are not current
> state evidence.

## Session status
- Active goal `goal-01a1934e` resumed from this handoff.
- Branch: `feat/security-principal`; HEAD at start: `e00628e`.
- Worktree is dirty and uncommitted. Nothing was pushed.

## Previously committed
- `e00628e` completed retry-delay attribution and dashboard telemetry repair. Before that commit, telemetry/config tests (28), wider latency/dashboard tests (168 + 12 subtests), and `git diff --check` passed.

## Completed in the resumed pass (uncommitted)
1. **Shutdown liveness:** `shutdown_runtime()` marks health UNREADY before closing admission; tests cover explicit service, runtime generation, and missing service.
2. **Streaming flush and timeout:** downstream chunks flush immediately. `downstream_write_timeout` / `FI_GW_DOWNSTREAM_WRITE_TIMEOUT` (30s default) bounds socket write+flush and restores the prior timeout. Timeout is classified as delivery failure, distinct from disconnect.
3. **Authentication throttle:** authenticated requests use an environment bucket `auth-env:<env>`, count absent and rotating-secret probes, and clear the bucket on valid credentials. The tradeoff is temporary environment-wide throttling when invalid probes reach the limit; the window expires and valid authentication resets it.
4. **Router reachability:** execution calls `resolve_with_fallback`; `[routing]` TOML now supports preferred targets, permitted fallbacks, required features, context, and cost. Generation routing checks credential health for declared credential identities, so exhausted/auth-failed alias targets are skipped before admission.
5. **Retry routing decision:** retries remain pinned to the selected target after dispatch. Re-resolving then could change provider/account/credential during one logical request and violate lifecycle/accounting ownership. This intentional invariant is documented in README.
6. **Disconnect disposition:** unified failed downstream-disconnect probes across streaming and pre-commit delivery paths as downstream disconnect/fail-closed, rather than sometimes classifying them as upstream timeout. Regression coverage added.
7. **Admission retry accounting:** logical requests that already consumed RPM now carry `skip_rpm_count` through shared admission probes, including initial, queued, and timeout checks. Also imported `math` for queue timeout calculation. This prevents a retry from being misreported as a client RPM violation.
8. **Jev credential selection:** `ops/launch_locus.py` now binds `LOCUS_JEV_API_KEY` only to the exact trailing `JevSlot` label, case-insensitively. Removed the unsafe `openrouter1` alias and substring matching that allowed the general OpenRouter row to shadow the dedicated Jev row. Inspected only the final four characters of the two key rows: OpenRouter1 ends `2a8b`; JevSlot ends `825e` (the requested `25e` suffix). The credential was not printed or copied into output. The Jeverb data-dir config already selects `jev-gateway` with `typesafe/jev-1.14`.
9. **Bounded loopback baseline:** ran `benchmarks/benchmark_mixed_providers.py` with 2 runs, 4 requests/run, and concurrency 4. Both runs returned 4 HTTP 200 responses with no errors/rejections; observed global peak concurrency was 4 and provider caps were respected. The tiny sample is provisional and is not live-provider or production qualification.
10. **Shared admission release recovery:** reproduced a capacity leak when `AdmissionController.release()` marked its ticket released before the delegated shared reservation completed. Pre-commit, post-commit, and local/shared mid-update faults are now covered. Local counter changes roll back before shared release; shared changes roll back on partial failure; the outer ticket commits only after both layers reconcile.

## Verification completed
- Authenticated throttle wiring: **6 passed**.
- Identity/config/control roll-up with local sockets enabled: **97 passed, 16 subtests passed**.
- Focused streaming/shutdown/security: **9 passed**.
- Transport/control/keepalive/observability roll-up with local sockets enabled: **76 passed**.
- Routing/config focused set: **50 passed**.
- Launcher credential-isolation suite: **21 passed**; safe runtime loader check selected the JevSlot row (length 73, final four `825e`).
- Admission deadline and hierarchy suite: **58 passed**; the two added logical-ticket RPM/timeout regressions passed.
- Disconnect/shutdown/observability focused run with local sockets enabled: **43 passed**.
- Final admission/deadline/hierarchy/credential/coordinator ownership group: **72 passed** before the final local-rollback expansion; the full suite below covers the final code.
- Full repository suite on the final dirty tree: **1917 passed, 1 skipped, 179 subtests passed, 1 deprecation warning** in 471.34s.
- `python -m compileall -q gateway fi_gateway.py ops/launch_locus.py` passed.
- The targeted benchmark completed as described above. Results are retained at `/tmp/locus-benchmark-resumed.json`.
- Additional actual-path loopback baseline: 3 bursts × 12 clients, global cap 4, provider caps 2, queue peak 4; 36 HTTP 200, 3/3 requested cancellations observed, zero gateway/provider errors, zero capacity rejections, and clean shutdown (active 0, queue 0, workers 0). Five idle single-request waves yielded total completion p50 86ms / p95 122ms / p99 128ms; burst queue-wait p95 reached 0.72s. These samples are small and synthetic. Artifacts: `/tmp/locus-adversarial-baseline-20261031.json`, `/tmp/locus-adversarial-idle-20261031.json`.
- `git diff --check` passed after the latest changes.
- The initial sandboxed roll-up had 14 socket permission failures; rerun with socket access passed. Do not count the initial run as product failures.
- **Jev runtime probe: INCONCLUSIVE.** The historical launcher PID and exact launcher path are not running now, and no restart/live probe was performed. The repository launcher selection bug is fixed and the dedicated row is configured, but gateway routing after restart has not been demonstrated.

## Remaining work, priority order
1. **Admission conservation follow-up:** challenge queue-drain wakeup, cancellation, retry re-admission, duplicate release, controller close, and generation replacement. Current tests cover pre/post shared commit plus local/shared update faults; they do not fully qualify every lifecycle transition.
2. **Read-only operational qualification:** identify the current service/process and effective config without printing environment secrets. Check actual liveness/readiness, health service wiring, credential-health persistence, and accounting durability. The exact historical launcher path was absent during the latest scan.
3. **Streaming failure matrix:** test partial frame/reset, missing terminal marker, first-token timeout, simultaneous cancellation/completion, and cleanup failure with exactly one truthful terminal disposition.
4. **Performance follow-up:** increase comparable idle/burst samples and instrument CPU, open connections, and upstream elapsed separately. Current local evidence suggests queue wait contributes to burst tails; no optimization is justified yet.
5. **Jev live route:** run the one-shot probe only after a gateway process is available; current launcher fix is covered locally but runtime routing/quota remains INCONCLUSIVE. Changes remain uncommitted and unpublished.

## Current dirty files
Original files: `gateway/runtime/server.py`, `gateway/runtime/http_wire_delivery.py`, `gateway/security/identity.py`, `test_gateway_runtime_shutdown.py`, `test_gateway_slow_consumer.py`, `test_gateway_runtime_security.py`.

Added/updated this pass: `gateway/config.py`, `gateway/config_env.py`, `gateway/config_file.py`, `gateway/router/execution.py`, `gateway/runtime/composition_helpers.py`, `gateway/runtime/generation_components.py`, `gateway/admission_shared_policy.py`, `gateway/admission_queue_request.py`, `gateway/admission_queue_wait.py`, `gateway/admission_queue_release.py`, `gateway/admission_shared_lifecycle.py`, `gateway/runtime/http_delivery_precommit.py`, `gateway/runtime/http_precommit.py`, `gateway/runtime/http_precommit_stall.py`, `gateway/runtime/http_streaming.py`, `ops/launch_locus.py`, `README.md`, `TASK-LEDGER.md`, `test_gateway_runtime_routing.py`, `test_gateway_runtime_composition.py`, `test_gateway_admission_deadlines.py`, `test_gateway_admission_hierarchy.py`, `test_credential_isolation_startup.py`, and this handoff.

## Useful commands
- `git status --short; git diff --check`
- Focused: `python -m pytest test_gateway_runtime_security.py::AuthThrottleWiringTests test_gateway_slow_consumer.py::WriteStreamFlushTests test_gateway_runtime_shutdown.py -q`
- Routing/config: `python -m pytest test_gateway_runtime_routing.py test_gateway_runtime_composition.py test_gateway_config_reload.py -q`
- Transport/control: `python -m pytest test_gateway_slow_consumer.py test_gateway_runtime_shutdown.py test_gateway_observability.py test_control_interface.py test_gateway_transport_keepalive.py -q` (local sockets required).

## Latest resumed qualification (2026-10-31)

- **Admission generation pinning fixed:** `RuntimeGeneration` stores the controller map as `controllers`, but `RequestCoordinator.prepare_request()` tried `admission_controllers` and silently skipped the missing field. It now maps the generation's `controllers` into the handler's request-local `admission_controllers`. Regression covers initial admission, runtime install/publication, release, retry, and final release against the original controller.
- **Malformed SSE fixed:** a local provider emitting malformed JSON `data:` followed by `[DONE]` previously returned a clean HTTP 200. Legacy terminal evidence now classifies malformed structured SSE payloads as protocol failures; framed adapters stop with a protocol error. Added a socket-level regression requiring failure and admission cleanup.
- **Focused verification:** 62 tests passed in 19.28 s across admission lifecycle, retry/cancellation, generation publication, malformed/truncated SSE, provider execution, and stream bounds.
- **Affected-module regression:** five complete modules passed: **173 tests, 13 subtests in 33.22 s** (`runtime_streaming`, `runtime_providers`, `runtime_composition`, `admission_deadlines`, `runtime_coordinator_execute`).
- **Live read-only state:** `fi-gateway.service` is active at PID 653821, running `/home/bamn/.fi-gateway/launch.py --port 18769`. Liveness 200/healthy; readiness 503/unknown with no core providers and credential-health persistence unconfigured. `FI_GW_OPERATIONAL_VIEWS`, `FI_GW_CREDENTIAL_HEALTH_FILE`, and `FI_GW_ACCOUNTING_MODE` are unset; source defaults accounting to memory. No status secret, credential material, or provider endpoint was queried. No restart/config mutation performed.
- **Next:** locally qualify readiness/health wiring and intended durability settings; expand streaming cases for partial-frame reset, first-token timeout, cancellation/completion race, and cleanup failure; then challenge admission across concurrent reload and controller shutdown. The active service is shared infrastructure; do not restart or reconfigure without explicit authorization.

## Streaming matrix continuation (2026-10-31)

- Implemented first-byte and read-idle timeout propagation from `HTTPAttemptSession` through `execute_attempt()` to the upstream socket reader. The prior loopback case waited past configured first-byte timeout after headers and was logged as a clean stream; it now settles as bounded `UPSTREAM_OUTCOME_UNCERTAIN`, releases admission, and records one upstream hit. Timeout socket state is restored during cleanup.
- Passthrough empty EOF now produces an incomplete terminal. The wire writer buffers SSE until complete event boundaries; a partial frame is discarded on interruption/settlement so it cannot be concatenated with the gateway interruption event. Added first-byte timeout and reset-mid-frame socket regressions.
- Added a barrier-driven downstream-cancel versus upstream `[DONE]` race test. It verifies one terminal log row, one upstream dispatch, and zero active admission/credential lease. Added adapter tests for stream-close exceptions and empty SSE.
- Full affected-module run with local socket access: **250 passed, 13 subtests passed in 85.17 s** across streaming, providers, pump, execution, coordinator execution, slow consumer, runtime composition, and admission deadlines. `compileall` and `git diff --check` passed. No full repository suite was run after these changes.
- Affected tests were run with the user's sandbox escalation authorization. No external provider was contacted; no live service was restarted or changed.
- Remaining qualification: alternate upstream response transports do not yet have direct first-byte deadline evidence; oversized unterminated passthrough SSE has no dedicated event-size cap/test; broader repeated cancellation stress remains open. These are not claimed as qualified.
- Added `test_read_idle_timeout_after_first_sse_event_is_incomplete`: the local production path preserves the already committed SSE prefix, sends an interruption error without `[DONE]`, settles below the configured 0.2 s idle deadline plus bounded overhead, performs one upstream dispatch, and releases active admission. Focused test: **1 passed in 3.37 s**.
- Final affected-module regression including this case: **251 passed, 13 subtests passed in 76.26 s** across streaming, providers, pump, execution, coordinator execution, slow consumer, runtime composition, and admission deadlines.

### Next pass

1. Add an oversized unterminated SSE test; the stream has a configured total-byte bound, but the wire-frame buffer has no separate event-size cap. Define a safe protocol-failure outcome before adding such a cap.
2. Exercise downstream write timeout and cleanup with consumer disconnect, then repeat the cancellation/completion race under bounded stress while checking request, admission, and credential conservation.
3. Locally qualify the opt-in health/readiness plus credential/accounting persistence path. Keep the live service untouched absent authorization.
4. Continue the admission challenge across concurrent generation replacement, controller close, and post-commit queue wakeup faults.

## Admission lifecycle completion and live wiring recheck (2026-10-31)

- Fixed release notification failure behavior. Shared waiter fanout now isolates a failed controller callback and continues; exceptions from the dispatcher or owner notification no longer turn an already committed release into a reported release failure. Shared and per-controller status expose wakeup failures. Regressions inject peer callback and dispatcher exceptions and confirm other queues claim the released capacity and ultimately drain.
- Found and fixed half-open probe rollback loss. An injected release counter failure previously restored active counters but left the circuit probe slot free and cleared the ticket marker. Rollback now restores probe count, marker, and transition metadata; retrying the same release commits once.
- Added controller-close coverage: queued work is rejected and dequeued, active work remains owned until its ticket releases.
- Added concurrent generation/admission qualification: six workers each admitted/released 40 requests while 20 generations published. Each request's config and admission map matched its pinned generation; concurrency stayed within 8; all seen controllers drained with zero accounting anomalies.
- Final admission lifecycle cohort: **87 passed in 22.49 s** (full hierarchy and deadline suites, coordinator readmission adversarial class, and generation tests). The loopback coordinator class needed the user's authorized sandbox escalation. An initial sandbox run failed to create local sockets and exposed one incorrect assertion in the new test; after correcting the assertion, the escalated run passed.
- Read-only live recheck: `fi-gateway.service` active/running, PID 653821, `/home/bamn/.fi-gateway/launch.py --port 18769`. Process env allowlist showed only `FI_GW_SHARED_ADMISSION=1`; operational views, credential-health file, and accounting mode were absent. Health and liveness returned 200; readiness returned 503 / unknown / not ready, zero core routes, generation 1 publication ready, credential-health persistence `configured=false`. No provider request, protected status query, credential read, service restart, or configuration mutation.
- Aggregate live readiness remains **FAIL** as wired. The active service is unchanged.

### Next pass

1. Continue streaming fault qualification with an oversized unterminated SSE event, downstream write timeout, repeated cancel/completion schedules, and disconnect during cleanup; preserve unknown outcomes and verify lease conservation.
2. Locally qualify opt-in health/readiness and credential/accounting durability settings without touching the active service.
3. Continue performance attribution only with comparable upstream-separated measurements; current loopback samples do not justify optimization.

## Streaming matrix expansion (2026-10-31)

- Added a real HTTP test for an unterminated SSE event larger than the parser's existing 1 MiB frame bound. It returns an error/interruption without relaying the event payload or `[DONE]`, dispatches upstream once, and releases admission. The wire pending buffer still has no separate event-size cap; it is subject to the existing total stream bound. Do not add a cap until post-commit error semantics are defined.
- Added a real slow-reader/write-timeout test: a client reads headers and then stops draining; at the configured 0.2 s downstream write timeout the upstream producer stops, and both admission and credential inflight return to zero. One upstream dispatch, no replay.
- Repeated the cancel versus `[DONE]` completion race across eight independent local socket runs: **8/8 passed**, each with one settlement, one dispatch, and no active reservation/lease.
- Final combined affected-boundary gate: **308 passed, 13 subtests passed in 136.55 s** across streaming, provider execution, pump, coordinator execution, slow consumer, runtime composition, admission deadlines, and admission hierarchy. `compileall` and `git diff --check` passed. No full repository suite was run after these changes.
- Remaining streaming limits: arbitrary cancellation interleavings remain unqualified; behavior for complete frames followed by an oversized frame needs explicit qualification; wire event buffer lacks its own cap; upstream close exceptions under simultaneous transport reset/timed write still need coverage.

### Final affected-gate addendum

- Added `test_precommit_withholds_prefix_before_following_oversized_frame`. With a valid frame and oversized unterminated event arriving before downstream commit, actual behavior is HTTP 504 `GATEWAY_PRECOMMIT_FAILED`; both frames are withheld, one upstream dispatch occurs, and admission drains. The first assertion assumed the valid prefix had already committed; it was corrected after the real-path observation.
- Final affected-boundary rerun: **309 passed, 13 subtests passed in 117.17 s**. This supersedes the earlier 308-test result.
- Source confirms unset `FI_GW_ACCOUNTING_MODE` means `memory`; the active process's allowlisted operational settings contain only `FI_GW_SHARED_ADMISSION=1`.

## Single-request latency attribution (2026-10-31)

- Made slow response headers, slow first body byte, slow first answer/tool output, and precommit withholding explicit per-request latency classifications. Failed precommit gates now record time held from first upstream byte through the gate decision; policy remains unchanged.
- Dashboard overview and request details show the dominant classification and available phase timings. Existing SQLite payload projection carries these fields without a schema migration.
- Added `python benchmarks/compare_fi_latency.py --model MODEL --prompt '...'`: one direct FI request followed by one equivalent local Locus request, with output cap defaulting to 128. It prints only timing/status data and the Locus request ID. It uses `LOCUS_API_KEY`/`LOCUS_BENCH_CLIENT_KEY` or hidden prompts; it does not read keys from `upgrade.txt`.
- Local focused gate: **28 passed in 7.34 s** (`test_dashboard_telemetry.py`, `test_precommit_watchdog_storm.py`, `test_gateway_transport_keepalive.py`), escalated because socket creation was denied in the sandbox. Compile, CLI help, and diff checks passed.
- After qualifying the comparison helper, idle pump deadline, and slowest-attempt request projection: **21 passed in 6.55 s** across comparison helper, dashboard telemetry, and watchdog tests, with dummy credentials and local loopback only.
- Full affected real-path streaming module: **12 passed in 17.49 s** with escalation for local sockets. One preexisting compatibility test emitted the expected legacy-environment deprecation warning.
- Added direct-mock versus actual in-process Locus handler coverage. An initial fixture hung because its HTTP/1.1 SSE response remained open; explicit close semantics fixed the mock. Final full streaming module: **13 passed in 17.56 s**. This is local integration evidence, not FI qualification.
- A separate module run briefly observed one active reservation immediately after HTTP 504. Five isolated repeats passed; source confirms response delivery precedes coordinator finalization. Changed the assertion to bounded eventual release (≤1 s) and the full streaming module passed **12/12 in 17.50 s**. No reservation lifecycle code changed.
- Canonical transport-policy recheck: **10 passed in 5.64 s** with local socket escalation. No legacy reuse setting was added to the benchmark, test, or direct transport-policy read path.
- **Live comparison INCONCLUSIVE/BLOCKED:** the approval reviewer rejected a credentialed FI model-list request because full-key external use was not explicitly authorized. No credential was sent; no workaround attempted. Need explicit authorization and a model/prompt choice before running one direct plus one gateway inference.
- Deprioritize batching, concurrency scaling, and connection-reuse benchmarking until a single FI request shows a measured Locus-side bottleneck. No latency improvement is claimed from this instrumentation-only change.

### Legacy service and one-request recheck (2026-10-31)

- Corrected the earlier process-name-only lookup: the service is active under the legacy script name at PID 653821 (`/home/bamn/.fi-gateway/launch.py`, cwd this checkout). Authenticated local status reports freeinference ready, 1 active request, 0 queued. The live request was left untouched.
- Startup receipt: 2026-10-31 16:57:02 UTC, code identity `9bd89718…`; current worktree identity `cbb42847…`. The process predates and has not loaded current instrumentation. No restart was done.
- Sanitized historical FI log: 5,750 FI rows, of which 5,357 have timing fields. For HTTP 200 rows, upstream service p50/p95/max = 4.58 s / 56.46 s / 888.93 s; headers = 1.54 s / 8.22 s / 16.46 s. First-event timing closely tracks headers. Old attempt records lack answer/tool, precommit, parser, and downstream-write timing, so we cannot locate the full latency split yet. This is prior runtime evidence, not a new live benchmark.
- 2,185 successful records have positive output-token usage. Output tokens divided by whole service duration is p50/p95 64.9/165.6 tok/s; it includes setup and response start and is not a decode-speed measure. Provider-side timestamps are unavailable.
- The running process has upstream connection reuse disabled under its inherited legacy setting; no config or environment value was changed. Do not infer that reuse would resolve multi-minute generations.
- Strengthened `test_gateway_runtime_streaming.py` to assert timing fields and ordering on valid chat-completions SSE through the real local handler. An initial assertion used the message-style fixture on a chat route; that fixture mismatch was removed. The corrected test passed: **1 passed**.
- No credentialed FI request, restart, or configuration mutation. Direct-versus-Locus FI latency remains **INCONCLUSIVE** until authorized; current local source is not what the active process is running.

## Dashboard live wiring and qualification (2026-11-04)

- Added one shared, bounded publisher for authenticated `/api/live` snapshots and `/api/events` SSE. Browser tabs share the same snapshot sequence and publisher; polling remains the fallback. Live gateway capacity stays separate from settled telemetry history.
- Wired the Overview to current capacity, settled request/token/retry/cost evidence, and freshness status. Reported, estimated, and unavailable usage remain distinct. Provider rows now include safe managed upstream credential status/fingerprint metadata and preserve configured idle routes.
- NVIDIA NIM is route `nvidia-nim`, provider `nvidia_nim`. Live status reports the route but no model capacity entries. It is currently idle and live inference is **UNQUALIFIED**; a model must be configured before a NIM inference check can run.
- Fixed live snapshot ingestion so newly appended settled records enter the incremental index before the shared snapshot is published. Fixed the Providers table's missing NIM display label. Added allowed audit events for client-key create/rotate/revoke, credential creation, and batch cancellation after browser qualification exposed rejected audit writes.
- Updated `ops/smoke_dashboard_browser.py` to verify shared two-tab updates, exactly-once settled history, gateway disconnect vs telemetry status, stale/missing telemetry, preserved unsaved policy/key selections, provider refresh, idle NIM visibility, and mobile navigation. Browser run passed on local loopback fixtures; no live provider was contacted.
- Qualification: `dashboard_telemetry` impact group **251 passed, 38 subtests passed**; focused dashboard audit test **1 passed**; compileall, `node --check gateway/dashboard.js`, `git diff --check`, and Chrome browser smoke passed. This is local synthetic/dashboard qualification, not deployment or provider qualification.
- Changed dashboard contracts and README claims were updated. Changes are committed in the accompanying dashboard commit.

### Remaining dashboard work

1. Deploy the committed dashboard to the single authoritative dashboard process/port, then verify its process identity, login, live stream, telemetry freshness, and NIM row. Do not start a second dashboard instance. No dashboard deployment or restart was performed in this pass.
2. Configure the intended NVIDIA NIM model and any required managed provider credential. Verify the route's model capacity and health status; only then run a bounded authorized NIM inference check.
3. Keep live provider latency and inference behavior **UNQUALIFIED** until exercised. The browser smoke and impact tests use synthetic/local fixtures only.

## Release qualification pass (2026-11-04, pre-commit)

- Admission: a latency contraction is counted only when it actually reduces
  the model limit. Degraded evaluations at the floor of 1 are recorded as
  `latency_contraction_noops`, do not refresh the hold-down, and do not
  overwrite the last real contraction metadata. Status exposes both counts;
  the dashboard provider projection carries the no-op count. Regressions in
  `test_adaptive_governor_recovery.py` cover floor no-ops, nonzero-hold
  recovery, and LRU eviction of the no-op state.
- Dashboard telemetry: `SQLiteTelemetryIndex.completeness()` now compares
  each tracked source's indexed offset against the file's current size
  (live backlog, `bytes_behind`, `live_sources`, basename-only source
  identity) and reports explicit `verification_state` /
  `verification_failures` from stat/inode checks. `DashboardData.live_snapshot()`
  drains up to 10 ingest batches per snapshot and reports
  `telemetry_current` only when the index is available, caught up, has no
  lost rotated sources, is verified, and is not reading an explicitly
  mismatched gateway log. An unknown gateway log source (older gateway, or
  a disconnected gateway) does not by itself make readable local telemetry
  unavailable; gateway connectivity and telemetry freshness stay separate.
  This corrects an attributable failure found by the dashboard browser
  smoke: the initial rule required `gateway_source_match is True`, so a
  gateway disconnect (which reports unknown) flipped telemetry to
  unavailable and failed `ops/smoke_dashboard_browser.py`.
- Verification (dirty tree): focused `test_adaptive_governor_recovery.py` +
  `test_dashboard_telemetry.py` 60 passed; `admission` impact group 73
  passed; `dashboard_telemetry` impact group 252 passed, 38 subtests passed,
  including compileall, `node --check gateway/dashboard.js`, Chrome browser
  smoke, and `git diff --check`. Full suite under the default group-writable
  scratch `TMPDIR`: 2766 passed, 16 failed, 1 skipped — all 16 failures are
  in `test_gateway_credentials_recipient.py` socket-parent trust checks and
  are an environment artifact, not a product defect: the same file passes
  25 passed, 1 skipped with a private 0700 `TMPDIR`, and `ops/qualify.py`
  uses a trusted temp root by construction.
- Documentation reconciled: README adaptive-capacity and operations-dashboard
  sections, and the `gateway/AGENTS.md` dashboard contract, now state the
  contraction no-op and `telemetry_current` rules above. Live-provider
  behavior remains UNQUALIFIED; no provider traffic was sent and no service
  was restarted or reconfigured in this pass.
