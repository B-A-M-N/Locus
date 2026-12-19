# FI Gateway Decomposition — Progress Ledger

Live tracking doc for the monolith -> `gateway/` package decomposition of
`fi_gateway.py`. Written to disk because session context keeps getting compacted.

Last updated: 2026-10-31

## 2026-10-31 systems-audit implementation update

The coordinator now delegates attempt preparation/execution, retry transitions,
and terminal settlement. HTTP request preparation, lifecycle invocation,
request-local callback state, and response finalization have separate owners.
Proxy body/target preparation and post-admission resource execution are split;
shared admission evaluation and reservation rollback are split. Request-local
handler state is reset on keep-alive boundaries, and generation-specific guard
and adapter-terminal policies are pinned per request.

Current spans: coordinator `execute_logical_request()` 244 lines;
`execute_coordinator_request()` 186; proxy `_proxy()` 208; admission `decide()`
74. These are orchestration functions whose policy/state owners are documented
below; size alone is not the acceptance criterion.

Qualification on the final handler-generation source: full pytest 1849 passed,
1 skipped, 179 subtests; `verify/run_all.py` 12/12; installed-wheel smoke 10/10.
Focused generation/guard tests passed 8/8. Wheel SHA-256:
`d63855acf92bc19dcc53eed9c5361b7655e69b3ebf1ba802096269f20b25b730`.
The full run includes two corrected source-location assertions, now checking
`gateway/config_file.py` and `gateway/streaming_writer.py`.

Remaining audit work: F-04 entrypoint compatibility import fanout is above its
numeric target; F-06 shared live-HTTP test-helper migration and reconciliation
of older `FINAL_CORRECTNESS_AUDIT.md` / `handoff.md` snapshots remain open.
Evidence and ownership details are in `TASK-LEDGER.md` row 78 and
`docs/runtime-ownership.md`.

### Hotspot responsibility audit — 2026-10-31

The three remaining execution boundaries were reviewed after the latest
extractions. `execute_logical_request()` owns lifecycle setup and loop ordering;
attempt preparation, one-attempt execution, retry authorization, and terminal
settlement are separate owners. `execute_coordinator_request()` orders typed
preparation, budget-denial response, session construction, lifecycle execution,
and response finalization; callback assembly/state and wire effects are owned
by the session, execution, and response modules. `_proxy()` orders request
authorization, typed body/target preparation, admission, typed rejection
responses, and the post-admission executor; request estimation and admission
policy execute through their controller/coordinator owners. These functions
remain sizable because they preserve stage order, but this pass found no
second implementation of retry, budget, admission, or wire policy inside them.
No further splitting is justified by this audit alone.

`GatewayHandler` now avoids mutable class defaults for request-local route,
identity, target, and guard state. Process-wide config/runtime services remain
class-bound for compatibility and reload publication; request reset and the
persistent-connection probe cover the demonstrated isolation risk. The broad
entrypoint fanout and old compatibility bindings remain a separate cleanup,
not a reason to move the handler class without a concrete ownership defect.

Still open from the audit: F-04's entrypoint dependency fanout remains above
its numeric target, although its CLI, control handling, proxy boundary and
request-local state have moved to owners. F-06 shared HTTP test-helper
migration and reconciliation of older `FINAL_CORRECTNESS_AUDIT.md` /
`handoff.md` snapshots also remain open. See `TASK-LEDGER.md` row 78 and the
implementation follow-up in `audit/SYSTEMS-AUDIT-2026-10-30.md`.

## 2026-10-27/28 security and central-gateway programme closeout

The decomposition above is the first half of the story. This section records
the second half, so the file stays a truthful state description rather than
a historical log. The authoritative task ledger is `TASK-LEDGER.md`.

**Current suite: 1190 passed, 132 subtests, exit 0 (at 11abbe0).** The 187/34 figure in the
table below is the pre-programme baseline.

| Area | Where it lives | Live-path status |
|------|----------------|------------------|
| Identity, scopes, quotas | `gateway/security/` | wired, enforced |
| Credential manager and rotation | `gateway/credentials/` | wired, opt-in via `GatewayHandler.credential_manager` |
| Provider adapters | `gateway/providers/` | wired, opt-in via `GatewayHandler.provider_adapter` (own auth scheme and own stream terminal vocabulary) |
| Model registry and routing | `gateway/models/`, `gateway/router/` | wired, opt-in via `GatewayHandler.model_router` |
| Request lifecycle state machine | `gateway/lifecycle.py` | wired, opt-in via `FI_GW_LIFECYCLE_V2` (unknown upstream outcome becomes UNCERTAIN, never an automatic replay) |
| Hierarchical admission | `gateway/admission.py` | shared automatically across multi-route generations; optional for one route via `FI_GW_SHARED_ADMISSION=1` |
| Cost accounting | `gateway/accounting/` | package complete; service built per generation, coordinator preflight/record/settle live behind `FI_GW_COORDINATOR_EXECUTE` |
| Configuration snapshots | `gateway/config.py` | wired, opt-in via `GatewayHandler.config_manager` and `FI_GW_CONFIG_RELOAD` (admin reload action, SIGHUP, per-request generation pinning) |
| Operational views | `gateway/observability/` | wired, opt-in via `GatewayHandler.operational_views` and `FI_GW_OPERATIONAL_VIEWS` (distinct liveness and readiness probes) |
| Acceptance harness | `verify/` | 11 checks, exit 0 |
| Packaging contract | `pyproject.toml`, `requirements-lock.txt`, `ops/` | complete, 21 tests |

**Integration Wave B (Phase 2-5 on the live request path).** The five Phase 2-5
subsystems are now reachable from the live request path, each behind its own opt-in
switch, each byte for byte unchanged when unconfigured: the adapter owns the
outbound auth scheme and the stream terminal-event vocabulary, the lifecycle
records an unknown upstream outcome as UNCERTAIN instead of replaying it, the
operational views are fed as requests are served, and configuration reload is
atomic with per-request generation pinning. Exercised by
`test_gateway_integration_phase25.py`.

**Independent reviews.** Phase 1 was reviewed APPROVE with six residual
findings R1-R6 (none P0, all documented and accepted). The Phase 2-5 plus
packaging surface was reviewed APPROVE_WITH_RESIDUAL_FINDINGS: no P0, P1 or
P2, two P3 findings, both of which the supervisor confirmed by direct probe
and fixed (ledger rows 33 and 34).

**Defects found and fixed by direct probe rather than by reading tests:**
the outbound status-credential header reaching an upstream, the latent
`ClientCredential.secret` / `GatewayConfig.status_api_key` repr leak, the
acceptance-harness log race, the provider-health view returning an unscrubbed
upstream error, the admission rollback decrementing counters it had never
incremented, and the credential manager revoking one provider key at another
provider.

**Rules that shaped the work.** Every new integration is opt-in: with the new
component unconfigured the behaviour is byte for byte unchanged. There is no
automatic key cycling to evade provider rate limits. Nothing has been
committed, pushed, merged, published or deployed.

## Ground-truth facts (verified this session)

| Fact | Value | Confidence |
|------|-------|------------|
| `fi_gateway.py` size (pre-extraction) | 5552 lines | CONFIRMED (wc -l) |
| `GatewayHandler` class | ~2048 lines (3505-5491) | CONFIRMED |
| `AdmissionController` class | ~1250 lines (1661-2872) | CONFIRMED |
| `fi_governor.py` | Superseded duplicate; implementation and standalone tests archived outside this checkout | CONFIRMED (no live imports; admission behavior is tested through `gateway.admission`) |
| Latest suite | **187 passed, 0 failed** (34 subtests passed) | CONFIRMED (full pytest run after final test-fixture corrections) |

The 170-passed / 6-failed entries below are historical snapshots from earlier
decomposition sessions. They are not the current baseline: those failures did
not reproduce in the October 26 full-suite run.

## 2026-10-26 gateway audit closeout

- Implemented the remaining audited request-boundary, streaming, telemetry,
  configuration, transport-status, priority-authentication, status-authentication,
  logging, and guard-availability fixes. See the focused tests in
  `test_locus_gateway_integration.py`, `test_locus_stub_integration.py`,
  `test_environment_boundary_p0.py`, and the cache-state tests.
- The last full run before removing the obsolete governor suite passed 217 tests
  and 34 subtests. The current full suite, after replacing the timing-sensitive
  SSE checks with deterministic stream/socket assertions and correlating redirect
  logs by request ID, passes **187 tests and 34 subtests with no failures**.
- `git diff --check` and Python AST parsing pass after the final edits.
- Archived `fi_governor.py` and its standalone test file at
  `/home/bamn/FI-gateway-archive/2026-10-26-review/`. The gateway has one
  admission policy owner: `gateway/admission.py`. Retained launcher exports in
  `fi_gateway.py` that current tests and callers still import.
- Five pre-existing `fi_gateway.py` backups are preserved in that same archive.
- No gateway service restart or live deployment change was performed.

## Historical six-test failure snapshot (not the current suite state)

1. `test_locus_gateway_integration.py::TestStreamingIntegrity::test_stream_diagnostic_callback_failure_does_not_break_read`
   — **Missing API, WIP.** `_iter_read()` has no `raw_chunk_observer` kwarg yet.
   Test was written ahead of the implementation. Not a regression.
2. `test_locus_stub_integration.py::test_stub_reported_as_success_is_the_bug_we_are_fixing`
3. `test_locus_stub_integration.py::test_repeated_stub_exhausts_bound_and_never_succeeds`
4. `test_locus_stub_integration.py::test_stub_then_real_completion_succeeds`
   — **Live production defect (the one we're fixing).** Warmup stub is served as
   HTTP 200 with headers committed but body withheld (`interrupted_after_commit`).
   80 of 82 stub log records are http=200. Tests assert status must be 503.
5. `test_recovery_deadlock.py::TestProbeIsNotBlocked::test_half_open_probe_bypasses_degraded_capacity`
   — **Stale test.** Asserts `_health_state == "degraded"` after a single 5xx on
   one model, but `environment_degradation_min_models` defaults to 2, so one
   model's failure must NOT degrade the whole environment. Intentional new
   behavior; test predates the knob.
6. `test_recovery_deadlock.py::TestFlappingIsBounded::test_config_validates_the_new_knob`
   — **Stale test.** Asserts `validate(config)` is truthy when
   `circuit_breaker_max_open_cycles = 0`, but validation now rejects `<= 0`.
   Intentional new behavior; test predates the validation.

Net: 4 of 6 are expected (1 WIP + 3 the target defect); 2 are stale tests to be
updated once the intentional behavior is frozen. Only the 3 stub tests are the
actual production bug.

## Extraction sequence (per plan)

Order: config -> routing -> admission -> recovery -> transport -> streaming ->
retries -> usage -> guard -> telemetry. Each extraction = independently
testable + reviewable. No big-bang rewrite. `fi_gateway.py` stays as a
compatibility launcher (re-export shim). Preserve the pre-existing dirty tree.

## Progress

### DONE — Extraction 1: `gateway/usage.py` (token accounting + cache normalization)
- Moved byte-exact (no retype) the 7 pure stdlib-only symbols:
  `estimate_tokens`, `estimate_serialized_input_tokens`, `CACHE_TOKEN_FIELDS`,
  `CacheEvidence`, `_cache_evidence`, `_cache_usage_anomaly`, `_cache_ratio`.
- `fi_gateway.py` now re-exports them (`from gateway.usage import (...)` at
  line 1274) so all call sites + the `from fi_gateway import ...` test surface
  keep working.
- `_provider_usage` deliberately LEFT in fi_gateway.py (it calls
  `_parse_sse_event`, a streaming helper — goes with the streaming extraction).
- fi_gateway.py: 5552 -> 5396 lines.
- Verification: full suite still **170 passed, 6 failed** (unchanged baseline).
  Import sanity OK. My edit delta vs pre-edit backup = -167/+11 lines only
  (surgical; WIP untouched).
- Pre-edit backup: `fi_gateway.py.bak-decompose-usage` (keep until committed).

### DONE — Extraction 2: `gateway/routing.py` (route identity + failure classification + rate-limit parsing)
- Moved byte-exact the 13 stdlib-only symbols from the "Stable route identity and
  failure classification" section: `EDGE_REJECTION_MARKERS`, `build_circuit_id`,
  `canonical_model_id`, `classify_failure`, `endpoint_id_from_url`,
  `join_upstream_url`, `rate_limit_scope`, `rate_limit_scope_source`,
  `retry_after_from_headers`, `retry_after_seconds`, `safe_rate_limit_metadata`,
  `_safe_provider_identifier`, `validate_route_identities`.
- Cohesion call: retry-after parsing stays here with failure classification (pure
  decoders), NOT in retries.py (which is attempt orchestration).
- `sanitize_unsupported_schema_patterns` deliberately LEFT in fi_gateway.py (it is
  request-body rewriting, a handler concern, and depends on a module regex).
- fi_gateway.py: 5396 -> 5165 lines; re-exports all 13.
- Verification: full suite still **170 passed, 6 failed** (baseline unchanged).
  Import sanity OK (classify_failure/canonical_model_id/join_upstream_url return
  correct values). Edit delta vs pre-edit backup = +17/-248, only the import block
  added (surgical; WIP untouched).
- Pre-edit backup: `fi_gateway.py.bak-decompose-routing`.

### Package state after 2 extractions
- `gateway/usage.py` (184 lines): token accounting + cache normalization.
- `gateway/routing.py` (272 lines): route identity + failure classification.
- `fi_gateway.py`: 5165 lines (was 5552). Both new modules re-exported for compat.

### DONE — Extraction 3: `gateway/config.py` (config model + env resolution + route resolution + startup validation)
- Moved byte-exact the config/env/route-selection section (orig lines 60-801):
  constants block (ActiveTab/deadline), `ClientCredential`, `GATEWAY_CREDENTIAL_HEADER`,
  `parse_client_credentials`, `GatewayConfig`, `validate_gateway_config`,
  `RouteContext`, `PRIMARY_PREFIX`/`PRIMARY_ANTHROPIC_PREFIX`, the LIVE
  `parse_upstream_spec`, `resolve_environments`, `ENVIRONMENT_SETTING_SUFFIXES`,
  `environment_overrides`, `_validate_environment_config`, `RouteResolutionError`,
  `resolve_route`. Also DELETED the dead docstring-only `parse_upstream_spec`
  (orig 145-167) and its stale "# Configuration" header — deduped to the single
  live definition now in config.py.
- config.py imports `endpoint_id_from_url, validate_route_identities` from
  gateway.routing (one direction, no cycle). 30 symbols total.
- `fi_gateway.py` re-exports the still-referenced subset (GatewayConfig,
  RouteContext, RouteResolutionError, resolve_route, resolve_environments,
  environment_overrides, _validate_environment_config, validate_gateway_config,
  GATEWAY_CREDENTIAL_HEADER, MAX_GATEWAY_QUEUE_WAIT_SECONDS) via a single import
  inserted at the TOP (right after stdlib), so module-level defaults referencing
  GatewayConfig bind before any later def/class.
- fi_gateway.py: 5165 -> 4542 lines.
- Verification: full suite still **170 passed, 6 failed, 29 subtests** (identical
  baseline; the 6 are the pre-existing WIP/stale/stub-defect tests, unchanged).
  `import fi_gateway` clean; re-exported GatewayConfig is the SAME object as
  gateway.config.GatewayConfig (identity preserved). config.py AST-parses + compiles.
- Pre-edit backup: none taken for this pass (prior `*.bak-decompose-*` do NOT match
  the pre-edit md5 57fb7b30...; extraction was guarded by md5-check + boundary
  cross-check + STAY-block-clear + compile-before-write, all asserted green).

### Package state after 3 extractions
- `gateway/usage.py` (184 lines): token accounting + cache normalization.
- `gateway/routing.py` (272 lines): route identity + failure classification.
- `gateway/config.py` (620 lines): config model + env resolution + route resolution + startup validation.
- `fi_gateway.py`: 4542 lines (was 5552). All new modules re-exported for compat.
- Next per plan: admission -> recovery -> transport -> streaming -> retries -> guard -> telemetry.

### DONE — Extraction 4: `gateway/admission.py` (the AdmissionController + its route/circuit state)
- Moved byte-exact THREE classes (verified byte-identical via AST substring match):
  `RouteCircuit` (orig 255-414, 6585 chars), `RateLimitState` (641-648, 245 chars,
  internal-only — NOT re-exported), `AdmissionController` (651-1852, 60999 chars,
  all 37 methods preserved, identical method set).
- Free-variable analysis (AST) determined the exact import surface; **no cyclic
  dependency**: none of the moved classes call a module-level function that stays
  in fi_gateway. admission.py imports from gateway.config / gateway.routing /
  gateway.usage only (one direction).
- fi_gateway re-exports `AdmissionController` + `RouteCircuit` (both referenced by
  kept code and/or the test import surface). RateLimitState stays private.
- fi_gateway.py: 4542 -> 3173 lines. admission.py: 1410 lines.
- Verification: both compile; `import fi_gateway` clean; re-export identity holds
  (`fg.AdmissionController is adm.AdmissionController`); controller constructs +
  get_status + _route run; full test-import surface resolves.
- Backup: `fi_gateway.py.pre-admission` (kept until committed).
- TEST RESULT — deterministic set unchanged from the 170/6 baseline: the exact 6
  documented failures reproduce (3 stub defect + 1 WIP missing-API + 2 stale tests).
  NOTE: `TestStreamingIntegrity` and the redirect-matrix boundary test are
  **timing-flaky** (real sockets/deadlines) — they flake 1-2/run IDENTICALLY in the
  pre-admission baseline (measured 1,2,1,1) and post-extraction (1,1,2). NOT a
  regression. Full-suite count oscillates 169-170 passed purely from that flakiness.

### Package state after 4 extractions
- `gateway/usage.py` (184), `gateway/routing.py` (272), `gateway/config.py` (620),
  `gateway/admission.py` (1410). `fi_gateway.py`: 3173 (was 5552).
- Next per plan: recovery -> transport -> streaming -> retries -> guard -> telemetry.

### DONE — Extraction 5: `gateway/retries.py` (request classification for retry/priority)
- Moved 4 PURE helpers byte-exact (verified identical vs `.pre-retries` backup):
  `classify_request_size`, `max_retries_for_size`, `classify_request_kind`,
  `kind_to_priority` (orig lines 313-361). Free-var analysis: only module deps are
  `json` + `GatewayConfig`; no I/O, no shared state.
- Re-exported at TOP of fi_gateway (identity check passes: `fg.X is rt.X`).
- fi_gateway.py: 3173 -> 3131 lines. retries.py: 61 lines.
- Baseline gate: full suite **170 passed, 6 failed** — identical failing set to
  baseline (the 3 stub-defect + 1 WIP-missing-API + 2 stale-test failures). No
  regression. Backup: `fi_gateway.py.pre-retries` (keep until committed).
- SCOPE NOTE: these are the retry-*classification* helpers only. Logical-request
  retry *attempt orchestration* lives in the shared runaway guard (via
  `_make_guard_bridge`); that stays until the guard.py extraction.

### recovery.py — NO independent extraction (folded into admission.py)
Investigated before creating a module. Verdict: **do not create gateway/recovery.py**
as a separate module — it would split one policy owner into two competing layers,
exactly what the goal warns against.
- All cooldown / circuit-breaker / capacity-adaptation logic already lives in
  `admission.py` (AdmissionController: 151 hits for cooldown|circuit|recovery|
  capacity|degrad|backoff|adaptive|throttl). AdmissionController owns circuit
  breakers + degradation + `circuit_breaker_max_open_cycles` force-close.
- Residual recovery-named tokens in fi_gateway.py are all noise: module docstring,
  re-export imports, `RequestLogEntry.circuit_id/circuit_state` (logging fields,
  stay), and `_make_guard_bridge` passing backoff to the guard (guard.py territory).
- The plan explicitly says boundaries are "not a mandate to create twelve large
  abstractions. Small modules can be combined where cohesion warrants it."
- The one genuinely separate concern — `environment_degradation_min_models` — is a
  config *knob* already in config.py, not standalone logic. Nothing to extract.
- fi_governor.py consolidation (the duplicated orphan) remains deferred to a later
  step per the existing decision below; it is NOT recovery logic.
- Net: plan step 4 "extract admission AND recovery" is satisfied by the admission.py
  extraction alone; recovery has no independent body left to move.

### Package state after 5 extractions
- `gateway/usage.py` (184), `routing.py` (272), `config.py` (620),
  `admission.py` (1410), `retries.py` (61). `fi_gateway.py`: 3131 (was 5552).
- Next per plan: transport -> streaming -> guard -> telemetry. (recovery folded.)

### DONE — Extraction 6: `gateway/guard.py` (runaway_guard discovery + type handles)
- Moved byte-exact the discovery + conditional-handle block (orig 92-150):
  `_load_runaway_guard`, `_RG`, `_GuardBridge` + its `if _RG is not None:` init
  (`_GuardConfig`, `_NoProgressBudget`, `_RetryPolicy`, `_Effect`), `GUARD_ENABLED`.
- **Cohesion call — `_guard_budget` STAYS in fi_gateway.** The characterization
  test `test_budget_returns_none_without_core` monkeypatches `fi._NoProgressBudget`
  and asserts `fi._guard_budget(...)` observes it. A function reads names from ITS
  OWN module globals, so `_guard_budget` must live where the test pokes (`fi_gateway`),
  reading the re-exported `_NoProgressBudget`. `_guard_budget` + `_make_guard_bridge`
  are the *usage/bridge* layer (GatewayConfig -> guard objects); guard.py is the
  pure *discovery + handles* leaf. This needed NO test change.
- **Path-anchor fix (byte-exact semantics, not byte-exact source).** The moved
  `_load_runaway_guard` used `here = dirname(abspath(__file__))`; from
  `gateway/guard.py` that resolves one level too deep and silently fails to find
  the `runaway_guard` package at `/home/bamn/runaway_guard/` (first 31 failures,
  all in `test_locus_stub_runaway.py`). Anchored `here` to the repo root via
  `dirname(dirname(abspath(__file__)))` so discovery candidates resolve to the
  exact same paths as before. Documented inline.
- **Re-export strategy.** Unconditional handles (`_RG`, `_GuardBridge`,
  `GUARD_ENABLED`, `_load_runaway_guard`) -> static import. Conditional type
  handles (`_GuardConfig`, `_NoProgressBudget`, `_RetryPolicy`, `_Effect`) ->
  `getattr(_guard_mod, name, None)` shim, because a static import would ImportError
  when the optional `runaway_guard` package is absent. Identical on every reachable
  path (`_make_guard_bridge` returns early on `if _GuardBridge is None`).
- guard.py: 81 lines. fi_gateway.py: 3131 -> 3084 lines.
- Verification: `test_locus_stub_runaway.py` (the suite this touches) = **34 passed,
  0 failed**. Full-suite failing set == baseline EXACTLY (empty NEW + empty FIXED
  diffs vs pre-guard baseline). Guard present in this env (GUARD_ENABLED=True,
  `_GuardBridge.__module__ == "runaway_guard.compat"`). All 6 gateway modules import
  clean. Backup: `fi_gateway.py.pre-guard`.

### Package state after 6 extractions
- `usage.py` (184), `routing.py` (272), `config.py` (620), `admission.py` (1410),
  `retries.py` (61), `guard.py` (81). `fi_gateway.py`: 3084 (was 5552).
- Next per plan: transport -> streaming -> telemetry. (recovery folded; guard done.)

### DONE — Extraction 7: `gateway/transport.py` + `gateway/streaming.py` (plan step 3)
Extracted both in one guarded pass (byte-exact slices, AST spans, free-var
verification, STAY-anchor checks, compile-before-write, smoke + rollback).

**transport.py (168 lines) — a LEAF.** `_iter_bytes`, `_transport_socket`,
`_set_transport_timeout`, `DownstreamClientDisconnected`, `_iter_read`. Stdlib
only (`http.client`, `select`, `time`, `typing.Optional`). No `from gateway`
imports (verified by assert on source). Owns raw upstream body reading with
socket deadlines + downstream-cancellation polling.

**streaming.py (466 lines) — depends only on leaves.** `_provider_usage`,
`StreamDiagnostics`, `_parse_sse_event`, `_sse_terminal_result`,
`_extract_output_text`, `_sse_has_assistant_output`, `_legacy_non_progressing`,
`_legacy_classify_terminal`, `_iter_sse_events`, `_upstream_body`. Imports
`_iter_read` (transport), `_cache_evidence` (usage), `_RG` (guard). Owns SSE
framing, the observational diagnostics collector, legacy terminal/no-progress
classification, provider-usage extraction, and `_upstream_body` (the
stream-lifecycle entry point: ties raw transport reads to SSE framing +
buffered/decompressed body delivery).

**Cohesion / cycle-avoidance decisions:**
- `_upstream_body` went to **streaming**, not transport. It is the stream-
  lifecycle entry point (plan assigns "stream lifecycle" to streaming) and it is
  the ONLY caller of both `_iter_read` (transport) and `_iter_sse_events`
  (streaming) — they form one cluster. This keeps transport a leaf.
- `_provider_usage` went to **streaming**, NOT usage.py. It needs `_parse_sse_event`
  (streaming) and usage.py needs `_cache_evidence` from it — putting it in usage.py
  would create a usage<->streaming cycle. streaming->usage is one direction.
- `_make_guard_bridge` (was embedded between the streaming spans at 861-890)
  STAYS in fi_gateway (reads `GatewayHandler.config`); the extraction skips it.

**Dependency graph (acyclic):** guard/usage/routing/config/retries = leaves;
transport = leaf; streaming -> {transport, usage, guard}; fi_gateway -> all.

**Re-export:** every moved symbol re-exported from fi_gateway (tests do
`from fi_gateway import (StreamDiagnostics, _iter_read, _iter_sse_events,
_sse_terminal_result, _provider_usage, ...)` and `fi._extract_output_text` etc.).
Re-export block inserted right after the guard re-export (line ~69).

**Verification:**
- Free-var analysis confirmed exact import surface; no unexpected deps, no cycle.
- Smoke: re-export identity holds (`fg._iter_read is tr._iter_read`,
  `fg._upstream_body is st._upstream_body`, `fg.StreamDiagnostics is st.StreamDiagnostics`);
  `_iter_sse_events`/`_iter_bytes` functional; `_make_guard_bridge` still callable.
- Deterministic failing set == predecessor EXACTLY (6 failures: 3 stub-defect +
  1 WIP-missing-API `test_stream_diagnostic_callback_failure_does_not_break_read`
  [needs `_iter_read(raw_chunk_observer=...)` kwarg, not yet implemented] + 2 stale
  recovery tests). Diff vs `fi_gateway.py.pre-tstransport` oracle: empty for the
  deterministic set.
- The only diff vs predecessor was in TIMING-FLAKY tests (`TestStreamingIntegrity`
  socket/deadline tests + redirect-matrix boundary subtests). Measured x5 runs on
  BOTH versions: pre-TS flaked 2/2/1/2/2 failed, post-TS flaked 1/1/2/1/1 failed —
  identical oscillation, NOT a regression. One flaky test flipped failing->passing.
- Unit tests directly exercising the moved helpers: 18 passed, 1 failed (the WIP
  missing-API test above, pre-existing).
- fi_gateway.py: 3084 -> 2535 lines. Backup: `fi_gateway.py.pre-tstransport`.

### fi_governor.py inspection — VERDICT: DUPLICATED POLICY (superseded orphan)
Answer to "two independent implementations or duplicated policy?": **duplicated.**
- Orphan: only `test_fi_governor_comprehensive.py` imports it; NOTHING in the live
  gateway does. The live controller is `AdmissionController`.
- It is a full parallel admission controller: `Governor` + `GovernorConfig` +
  `ModelCapacityController`, with a near-identical public surface (acquire/
  release/report_429/report_5xx/report_transport_error/report_success/close/
  get_status) and the same policy family: global+per-model concurrency, 429
  cooldown, 5xx circuit-break, degraded state, fair per-client round-robin queue,
  logical-request retry budget, latency-EWMA contraction, adaptive recovery step.
- Two members of the orphan's surface have NO live equivalent; the earlier
  "same public surface" wording overstated the equivalence and is corrected:
  - `report_provider_pause` does not exist in the live tree at all. It had ZERO
    callers in the entire HEAD tree (only its own definition), and the capability
    it provided SURVIVED by a different route: `report_429`
    (`gateway/admission.py:2027`) and `report_transport_error`
    (`gateway/admission.py:2097`) write `_model_paused_until` /
    `_model_pause_reason`, and admission honours that pause
    (`gateway/admission.py:1186`, `1279`, `1285`, `1318`, `1772`). No model-pause
    capability was lost with the orphan.
  - `get_logical_requests` is likewise not a live public method. The live
    equivalents are `begin_logical_request` (`gateway/admission.py:738`) and
    `complete_logical_request` (`gateway/admission.py:806`), with the aggregate
    counters surfaced as `logical_requests_total` / `physical_attempts_total`
    and through `get_status`.
- Duplicate pure helpers also exist live (now in usage.py/routing.py):
  `estimate_tokens` (governor's is a SIMPLER, older variant), `classify_request_size`,
  `max_retries_for_size`, `classify_request_kind`, `kind_to_priority`,
  `_parse_retry_after` (= retry_after_seconds), `RequestLogEntry`.
- The live AdmissionController is a STRICT SUPERSET / the more-evolved version:
  - Latency baseline = **rolling MEDIAN** of recent samples (AdmissionController
    `report_success`), vs governor's **first-sample** baseline. The live code
    comment states this is deliberate (first-sample treats heavier workload as
    anomalous).
  - Environment degradation gated by `environment_degradation_min_models`
    (multi-model), vs governor degrades on a single model's 5xx streak.
  - Circuit breaker has `circuit_breaker_max_open_cycles` force-close; governor
    uses exponential probe backoff only.
- Governor is the INFERIOR code (evidence it's the stale predecessor):
  - `GovernorConfig` declares `model_max_concurrency` TWICE (lines 37 & 39).
  - `token_bucket_capacity`/`token_bucket_refill_rate` are declared but NEVER
    referenced anywhere in the admission path (dead config).

### Consolidation completed
- Policy ownership is `gateway/admission.py` (+ recovery knobs in
  `gateway/recovery.py`).
- The old `fi_governor.py` implementation had no production imports and encoded
  stale behavior that diverged from the live controller. The current integration
  suite directly covers live admission, cooldown, circuit, priority, fairness,
  retries, and metrics. The obsolete implementation and standalone tests were
  archived outside the release checkout rather than retained as a second policy
  implementation.
- Compatibility exports used by current clients/tests remain in `fi_gateway.py`;
  removing those would break the documented launcher surface without improving
  policy ownership.

### DONE — Extraction 8: `gateway/lifecycle.py` (retry-policy decisions) — plan step 5a (first slice of RequestLifecycle)

Goal step 5 asks for a `RequestLifecycle` orchestrator separate from the HTTP
handler. `_proxy()` (1092 lines) is NOT byte-extractable: it is deeply coupled
to `self` (HTTP I/O, admission, forward, stream, log, ctl, guard) and its
completion/streaming branch is covered only by the flaky socket tests. A
one-shot move would be a big-bang against a partial oracle — explicitly
forbidden by the plan ("No big-bang rewrite") and the goal ("do not create
independent retry/cancellation/completion authorities"). So step 5 is done as a
SEQUENCE of safe slices; this is slice 5a: relocate the PURE retry-policy
decisions into the new lifecycle module, keeping `_proxy()` the sole orchestrator.

- New module `gateway/lifecycle.py` (47 lines) holds two pure functions, moved
  byte-exact from `GatewayHandler`:
  - `retryable_failure(status, category) -> bool`  (was `_retryable_failure` staticmethod)
  - `retry_delay(config, attempt, retry_after) -> float`  (was `_retry_delay`; `self.config` -> `config` param)
- `GatewayHandler._retry_delay` / `_retryable_failure` are now thin delegators
  (call sites in `_proxy()` and the `test_edge_rejection` staticmethod surface
  unchanged). Re-exported into `fi_gateway` namespace alongside prior modules.
- Free-var check: `_retryable_failure` has no free vars beyond its params
  (pure). `_retry_delay` depends only on `config` + `retry_after_seconds` import.
- Byte-exactness: `self.config.retry_base_seconds` / `2 ** max(0, attempt)`
  retry-policy arithmetic no longer appears in `fi_gateway.py` (only a
  governor pass-through of `retry_base_seconds` at line 434, unrelated).

Oracle (full suite, baseline vs post):
- Baseline (pre-lifecycle): 8 failed, 175 passed.
- Post-lifecycle: 7 failed, 176 passed.
- Delta = exactly ONE test: `test_downstream_close_is_detected_while_sse_upstream_is_idle`
  failed in baseline, passed post. Confirmed FLAKY in isolation (4 failed /
  1 passed over 5 runs). It is a pre-existing streaming-timing failure, NOT a
  regression from this extraction (which touches only retry policy).
- => Failing set unchanged modulo known flakiness. Extraction is behavior-preserving.

### Package state after 8 extractions
`gateway/`: admission, config, guard, lifecycle, recovery, retries, routing,
streaming, transport, usage + guard/runaway_guard package. `fi_gateway.py`
~2523 lines (from ~5450 at project start). Remaining: RequestLifecycle slices
5b+ (state-machine extraction from `_proxy()`), then telemetry hooks (step 6).

## Confirmed defects — flagged per goal step 1 ("independently flag existing
defects rather than preserving them as desired semantics"). NOT fixed here.
Verified 2026-10-26 against fi_gateway.py md5 94c2e50… (pre-lifecycle) / after
extraction 8. These are the gateway's OWN regression tests failing, i.e. the
codebase's stated invariants are currently violated.

### P0 — Provider warmup STUB is streamed to the client as HTTP 200 success — FIXED 2026-10-26
- Evidence (was CONFIRMED, now RESOLVED): 3 tests in test_locus_stub_integration.py
  were failing; all 6 tests in that file now pass, deterministically (re-run 6/6).
  - test_stub_reported_as_success_is_the_bug_we_are_fixing — stub yielded 200,
    expected 503 GATEWAY_PROVIDER_STUB; warmup text leaked to client.
  - test_repeated_stub_exhausts_bound_and_never_succeeds — 200, expected 503.
  - test_stub_then_real_completion_succeeds — upstream called once (no retry);
    expected 2 (one retry after the stub).
- Root cause (CONFIRMED, line-level): the terminal-event classifier short-circuited
  on OUTPUT PRESENCE before consulting the guard.
  - gateway/streaming.py:271 `_sse_has_assistant_output` returns True for any
    terminal event whose `output_text` is non-empty.
  - fi_gateway.py:828 `classify()` did
    `if metrics["stream_has_assistant_output"] or _sse_has_assistant_output(chunk):
    return None` — forward as real work WITHOUT asking the guard.
  A warmup stub is a single `response.completed` event that DOES carry `output_text`
  (the boilerplate), so it was forwarded verbatim: 200 committed, warmup text
  streamed, no retry. The output-presence heuristic could not separate warmup
  boilerplate from a genuine answer.
- FIX (applied, minimal): dropped the `_sse_has_assistant_output(chunk)` term from
  the `classify()` short-circuit (fi_gateway.py:828), keeping the
  `stream_has_assistant_output` term. Rationale: the retained term still protects
  the documented Anthropic case (real long response = early frames carry text,
  terminal `message_stop` is content-free — once earlier frames had output we
  forward without re-litigating). The dropped term was the defect: it exempted a
  terminal carrying its OWN output, which is exactly the warmup-stub shape. Such a
  terminal now reaches the existing phrase detector `_legacy_classify_terminal`
  (streaming.py:350-356, matches "the model is starting up" -> "model_warming")
  and the shared guard, which were already present but bypassed. Backup:
  fi_gateway.py.bak-stubfix. Comment at the site updated to record why.
- Verification (before/after isolated on the stubfix backup):
  - FIXED (pre minus post): the 3 stub tests.
  - No NEW regressions. The only before/after "swap" was between two KNOWN-FLAKY
    streaming tests (downstream_close <-> healthy_sse), which trade places between
    runs independent of this change (healthy_sse: 2 passed / 4 failed in 6 isolated
    runs; downstream_close: 4 failed / 1 passed in 5). Full suite: 7 failed ->
    4 failed; the remaining 4 are all pre-existing (P1 half_open_probe, P2
    config_validates, and the flaky streaming class), unchanged by this fix.
- Regression coverage that now passes: test_large_prompt_short_real_answer_succeeds
  ("Yes." -> 200, no retry), test_cache_zero_with_legitimate_work_succeeds (real
  work -> 200, no stub misclassification), test_fuse_backstop_is_independent_of_
  classifier (classifier disabled -> fuse still bounds) all green.
- Impact: the gateway's PRIMARY function (catch provider warmup/stub responses,
  retry or fail loudly instead of leaking them) is currently broken for the
  clean-completion stub shape. The exact commit-before-classify line lives in the
  streaming loop (_send_stream_response / gateway/streaming.py); pinned during fix.

### P1 — Health state does not degrade to "degraded" on the expected trigger
- Evidence (CONFIRMED): test_recovery_deadlock.py::test_half_open_probe_bypasses_
  degraded_capacity — `assert controller._health_state == "degraded"` got 'healthy'.
- Impact: adaptive-capacity / degradation gating may not engage when expected.

### P2 — Buggy test: asserts the opposite of what validation enforces
- Evidence (CONFIRMED): test_recovery_deadlock.py::test_config_validates_the_new_knob
  sets circuit_breaker_max_open_cycles = 0 then `assert validate(config)`; but
  validate_gateway_config raises ValueError on <= 0. The prior line
  `assert "..." in validate(config) or True` is a tautology (always passes),
  indicating a half-written assertion. Test vs production inconsistency — needs
  author reconciliation (likely should be `with pytest.raises(ValueError)`).

### Flaky streaming tests — RE-CHARACTERIZED 2026-10-26: NOT simple tight-threshold
flakes; fail via socket TimeoutError, load-sensitive. Do NOT loosen thresholds
(that would mask a real streaming-timeout symptom — goal forbids preserving
defects as desired semantics).
- test_healthy_sse_events_reach_client_before_stream_ends: on failure the client's
  `response.readline()` raises `TimeoutError: timed out` — the FIRST SSE event does
  NOT reach the client within the urllib 2s at all (not an assertLess(elapsed<0.5)
  miss). Upstream emits the first event immediately, so a 2s stall points to the
  streaming/timeout path: config uses first_byte_timeout=0.2 and the gateway's
  disconnect-poll (select, ~0.25s) runs before the upstream read. Passes ~4/8 in
  isolation, worse in the full suite (resource contention). STRONGLY SUPPORTED:
  real timing-sensitivity in the first-byte/stream startup under load, not mere
  assertion tightness. Needs profiling of the first-byte-timeout vs disconnect-poll
  interaction before any change.
- test_downstream_close_is_detected_while_sse_upstream_is_idle: on failure also a
  socket TimeoutError; passes 4/5 in isolation, worse in full suite. Same family.
- Both are the gateway's OWN regression guards for streaming liveness / downstream
  cancellation. Treat as defects-to-investigate, not flakes-to-suppress.

### P2 (deterministic, NOT flaky) — `_iter_read` missing `raw_chunk_observer` API — FIXED 2026-10-26
- test_stream_diagnostic_callback_failure_does_not_break_read is a DETERMINISTIC
  unit test (no threads/timing). Failed with
  `TypeError: _iter_read() got an unexpected keyword argument 'raw_chunk_observer'`.
- Ground truth (git): `git log -S raw_chunk_observer` finds the name NEVER existed
  in transport.py/fi_gateway.py (single "Initial commit", carved from home repo).
  The test expected a PUSH observer hook on `_iter_read`; production observed raw
  chunks via a DIFFERENT design — `StreamDiagnostics.observe_raw_chunk` (PULL,
  streaming.py:84), whose own test passes.
- FIX (applied, backward-compatible): added `raw_chunk_observer=None` to
  `_iter_read` (gateway/transport.py) with a nested `_observe()` that calls it per
  chunk and SWALLOWS any exception (a failing diagnostic can never break/alter the
  read). Default None = zero behavior change for the 3 existing callers
  (streaming.py:397 + 2 test sites). Also a natural telemetry instrumentation hook
  (goal step 6). Verified: the test passes; 19 transport/streaming/socket tests
  green; full suite 8 -> 2 failed.

### Remaining oracle gaps (both DETERMINISTIC, both in test_recovery_deadlock.py —
admission/recovery domain, NOT streaming; both are STALE TESTS vs a deliberate
production design, not product bugs — flagged, not auto-changed):
- test_half_open_probe_bypasses_degraded_capacity (P1): asserts
  `controller._health_state == "degraded"` after a SINGLE attributed 5xx
  (`report_5xx(model="glm")`). Production (admission.py:1104-1108) deliberately
  degrades the ENVIRONMENT only on broader evidence — `models_failing >=
  environment_degradation_min_models` OR an UNATTRIBUTED 5xx streak
  `>= circuit_breaker_threshold`. A single model's 5xx is contained by that model's
  own limit+circuit by design (comment at admission.py:1094-1100). So the test's
  setup assumes the older single-5xx->degraded behavior that the code intentionally
  changed. To fix the test: trigger degradation the current way (unattributed 5xx,
  or >= environment_degradation_min_models distinct models), keeping the probe-
  bypass assertion that is the test's real intent.
- test_config_validates_the_new_knob (P2): sets circuit_breaker_max_open_cycles=0
  then `assert validate(config)`; validation raises on <= 0. The prior line's
  `... or True` tautology signals a half-written assertion. Test vs production
  inconsistency — likely should be `with pytest.raises(ValueError)`.

## External code-convergence audit — remediation (2026-10-26)
An external read-only audit re-inspected the tree and confirmed the two known
test failures PLUS additional findings. Every concrete claim was re-verified
against ground truth before acting. Remediation order followed the audit's own
priority (release blockers first).

### P0 — environment credential isolation — FIXED
- `_forward` resolved the upstream key with a staging-vs-everything conditional:
  every non-staging environment (dev/test/qa) silently received `FI_GW_API_KEY`
  (production). Confirmed at fi_gateway.py old:2170-2174.
- Fix: new `resolve_upstream_credential(environment, provider_id)` binds the key
  to the exact env identity (`FI_GW_<NAME>_API_KEY`), keeps `FI_GW_API_KEY` as a
  PRIMARY-ONLY compat alias, `FI_GW_STAGING_API_KEY` for staging, and returns ""
  (pass-through) otherwise — never substitutes another env's key. Credential is
  now resolved ONCE per logical request in `_proxy` and threaded into `_forward`
  so it is preserved across retries (audit point 6).
- Regression: test_environment_boundary_p0.py::TestUpstreamCredentialIsolation
  (7 tests: prod-alias-primary-only, no cross-env fallback, own-key, staging,
  hyphenated name, fail-closed-to-empty, end-to-end no-fallback).

### P0 — per-environment auth policy not enforced by handler — FIXED
- `_identify_client` read the shared base `self.config.client_identity_mode`;
  env-level `CLIENT_IDENTITY_MODE` overrides (applied only to each admission
  controller) were ignored by the HTTP handler → auth bypass for overridden envs.
  Confirmed: handler.config = base config (fi_gateway.py old:2502); overrides go
  to AdmissionController configs only.
- Fix: `_identify_client` now reads `self._ctl().config` (effective per-env
  config). Added cross-field startup rejection in `_validate_environment_config`
  (config.py): an env flipped to `authenticated` with no `client_credentials`
  now fails at startup instead of rejecting every request at runtime.
- Regression: test_environment_boundary_p0.py::TestEnvironmentIdentityPolicy
  Enforcement (3 tests: reject-authenticated-without-creds, accept-with-creds,
  effective-mode-via-controller).

### P1 — three divergent environment-degradation authorities — UNIFIED
- report_5xx (breadth), report_transport_error (any single model OPEN → degrade),
  and _update_health_state rate_limited→degraded (aggregate 5xx count) used 3
  different rules. Confirmed admission.py 1104-1108 / 1142-1143 / 637-640.
- Fix: new `_environment_degraded()` single eligibility helper (breadth across
  distinct attributed models — 5xx OR transport — or unattributed 5xx streak ≥
  breaker threshold). All three sites now consult it. Added
  `_recent_transport_error_by_model` (mirrors `_recent_5xx_by_model`, pruned in
  `_prune_windows`) so genuine env-wide transport outages still degrade while a
  single model's transport fault stays contained.
- Regression: test_recovery_deadlock.py test_single_model_failure_is_contained,
  test_single_model_transport_error_does_not_degrade,
  test_transport_error_breadth_degrades_environment.

### Package-1 — two known stale tests repaired (audit's exact guidance)
- test_half_open_probe_bypasses_degraded_capacity: fixture now establishes
  degradation the current model-aware way (env_degradation_min_models=2; report
  5xx for glm → still healthy, then a 2nd distinct model → degraded). Probe-bypass
  intent preserved. Added test_single_model_failure_is_contained.
- test_config_validates_the_new_knob: replaced tautology/inverted assertions with
  positive + zero + negative ValueError checks (was `... or True`).
- test_recovery_deadlock.py now 16 passed (was 14, +2 new).

### Oracle status after audit remediation
- Deterministic suite: green (201 passed in one clean full-suite run).
- Residual flakiness is PRE-EXISTING and unrelated to these fixes:
  (a) TestStreamingIntegrity timing tests (swap between runs, pass in isolation);
  (b) GatewayBoundaryTests::test_redirect_matrix mock-server status artifact
  (reproduces on the CLEAN baseline with my changes stashed; wrong status varies
  302/303/307 run-to-run — a mock-server/port artifact in that test's harness).
- Step-5 (RequestLifecycle) gates (2) and (3) from the prior assessment are now
  resolved: the recovery/degradation oracle is trustworthy and both stale tests
  are repaired. The flaky streaming/redirect tests remain the only non-determinism
  and are independent of the admission/credential/lifecycle code paths touched.

## Step-5 (RequestLifecycle) readiness assessment — 2026-10-26
- _proxy() is ~1092 lines with 87 distinct local variables, 29 reassigned
  (transitioning). log_entry loaded 242×, route_model 40×, attempt store4/load21.
- The attempt-transition decision is SCATTERED across ≥3 paths (forward 1456,
  streaming 1653, stub 2015), each with different conditions and intertwined with
  admission re-queueing, log_entry mutation, and nested closures
  (send_retry_failure). There is NO single cohesive pure transition block to
  extract byte-exact.
- VERDICT: the full orchestration move is NOT a safe single step and must be a
  sequence of verified slices. Oracle status after 2026-10-26: item (1) fix-P0 is
  DONE (stub detection green). Remaining gates before step 5: (2) stabilize the
  flaky streaming tests (downstream_close / healthy_sse — timing-sensitive, swap
  between runs; they make the streaming branch an unreliable verification oracle),
  and (3) resolve P2 (buggy test). P1 (health-state degradation) is a separate
  behavioral defect to triage. THEN do incremental RequestLifecycle state-object
  adoption with a trustworthy oracle.

## Safety
- Do NOT restart the running `fi-gateway.service` from a half-done extraction.
- Keep `fi_gateway.py.bak-decompose-usage` until each extraction is committed.

## 2026-10-29 — P0-3/P0-4 live cutover status (feat/security-principal, uncommitted)

- `_proxy` delegates to `gateway/runtime/http.py::execute_coordinator_request`
  behind `FI_GW_COORDINATOR_EXECUTE`; anything outside the adapter endpoint
  set (or with no bound adapter) returns `"fallback"` to the legacy loop.
- Proven: `test_gateway_runtime_coordinator_execute.py` (12 tests) and
  `test_gateway_runtime_cutover_live.py` (real `build_runtime` + real HTTP).
- `ProviderTarget` carries provider+account so preflight and record share
  one accounting identity (was: holds in `probe`, charges in `""`).
- Known deltas before legacy removal: coordinator now releases the
  physical ticket before backoff/cooldown and re-admits after (row 76
  DIRECT RE-ADMIT, resolved); `_legacy_generation`
  drops `coordinator_execute`/adapter-dict (flag needs installed Runtime).
  Cancellation/disconnect (row 72: `CLIENT_DISCONNECTED` split) and
  mid-request reload/generation pinning (row 75) ARE proven end-to-end.
  Update 2026-10-29 (evening): `_forward` is removed; `_proxy` is a thin
  delegate (coordinator stages + `execute_coordinator_request` loop +
  `settle_delegation`) with no fallback execution authority left.

## 2026-10-29 — commit observation + provider-aware pricing (uncommitted)

- `execute_logical_request(..., output_committed=...)`: wire-observed
  commitment is recorded on the logical request; `evaluate_retry` refuses
  and a `ReplayBlocked` backstop breaks the loop, so committed bytes never
  replay. Executor passes `state["headers_sent"]` and closes on cancel.
- `CompositePriceTable.lookup_for_provider` + `lookup_result`: (provider,
  model) exact pricing; same model name on two providers charges each
  provider's own rate, unknown providers stay unpriced.
- Former residual, now FIXED (ledger row 72): cancelled-by-downstream
  attempts classified as UPSTREAM_OUTAGE via a `NameError`. Root cause was
  a bare `outcome` reference in `_finish_stream` (now `pumped.outcome` →
  `CLIENT_DISCONNECTED`) plus a `_terminal_telemetry` skip so cancels
  never record a terminal provider failure.
