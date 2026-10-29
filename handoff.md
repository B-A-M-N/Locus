# FI Gateway — Handoff

**Repository:** `/home/bamn/FI-gateway-release`
**Branch:** `feat/security-principal`
**Base commit:** `e16cef7` ("fix: enforce gateway environment boundaries")
**Date:** 2026-10-28
**Objective:** complete the decomposition of `fi_gateway.py` into the `gateway/`
package and recompose the modules into a fully functional, independently
maintainable gateway.

---

## 1. Where things stand

The `gateway/` package owns the gateway's behaviour; `fi_gateway.py` is the
compatibility launcher that wires it together and re-exports the legacy
public surface.

**Extraction progress:** `fi_gateway.py` has gone **4616 → 3241 lines**
(-1375). The full suite is **1190 passed, 132 subtests, 0 failed**
(Waves A–D committed: `8aec91e`, `ddf069`, `9239d11`, `533282c`;
recomposition Wave C through `6d1da0c`).

### 1.5 Recomposition waves A–D (all committed, all gates green)

| Wave | Commit | What landed |
|---|---|---|
| A — generation integrity | `8aec91e` | `gateway/runtime/` created (`context`, `composition`, `composition_helpers`, `coordinator`, `http`, `server`); `RuntimeGeneration` with frozen mappings; atomic `install_generation`; shared-budget rebind outside creation branch; adapter maps rebuilt from candidate every generation |
| B — coordinator integration | `ddf069` | `resolve_plan`/`resolve_execution`/`acquire_credential` (target-bound provider+account, env credential policy for passthrough), `RequestResources` owns lease/admission/budget scope |
| C — executable provider integration | `9239d11` | `gateway/providers/execution.py::execute_attempt` (capability check, `build_request`, shared transport, classify/parse/interpret, `OutcomeEvidence`); fail-closed auth-scheme (no Bearer default) |
| D — accounting + observability | `533282c` | `build_generation` constructs/attaches `AccountingService` (disabled/memory/durable modes, fail-closed `REQUIRE_PRICING`/missing-path startup errors, previous-service reuse across reloads, fresh durable opens reconcile to `UNCERTAIN`); ledger lifecycle (`note_dispatch`/`reconcile_unsettled`/`attempt_state`, both backends, idempotent dupe attempts); coordinator `note_attempt_dispatch` + `record_attempt_result` (REPORTED provenance preserved); `observation_from_attempt` bridge in `gateway/accounting/usage.py` |

Per-wave gates: `pytest -q`, `verify/run_all.py` 11/11, `git diff --check` +
`--cached --check` clean, `python3 -m build`, clean-env wheel import.

| Wave (Oct-28 re-review) | Commit | What landed |
|---|---|---|
| 1+4+6 module-side | `377631f` | `with_policy` policy-view sharing via shared counter cell (fixes int-rebind divergence); frozen installed config copies (`freeze_config`) at build/prepare/legacy-pin/adopt; stale-base install rejection; `RequestResources` close-guard + release-error diagnostics; typed `PreDispatchValidationError` (bare `ValueError` → UNKNOWN); finite stream/buffered byte bounds; observe/enforce budget split with validated price files + composite ambiguity fail-closed; `IdempotencyConflictError`; versioned usage-detail persistence; derived-guard cross-visibility covered by test |
| Full suite at commit | — | **1104 passed + 132 subtests, 0 failed**; `verify/run_all.py` 11/11; build + clean-env wheel ok |
| C slices 1–4 (coordinator stages wired) | `55fd1d0`, `f3c08fd`, `263de51`, `8e942f6` | `_proxy` delegates accept/pin/authorize, executable-target binding, target-bound credential lease into scope, and admission (`acquire_admission` + frozen `AdmissionRejection` exact legacy mapping) through `RequestCoordinator`; response serialization unchanged underneath |
| C core (attempt loop) | `ed673e8` | `RequestCoordinator.execute_logical_request`: lifecycle-owned attempts via adapter `execute_attempt`, `decide_after_failure` every retry verdict, UNKNOWN→UNCERTAIN never replayed, truncated 200 fails, `retry_wait` spacing, budget settles on every exit; 13 injected-execute tests |
| C proof (socket-level) | `6d1da0c` | Real local upstream + real adapter through the coordinator loop: 200 on one hit, 429→retry→200, 500 exhausts budget, 401 unretried, truncated SSE UNCERTAIN without replay, full SSE completes |
| D bridge (gateway-only) | `727807e` + `11abbe0` | `forward_via_adapter` (adapter serialization + isolated transport, legacy 4-tuple or None) + `normalize_upstream_open` shared by both paths + FI sanitized client-header merge; byte-identical to legacy `_forward` on 200/500/401/redirect/refused-connection (9 parity tests). Monolith untouched by operator direction: the `_proxy` wire-up was reverted; bridge staged in modules only |
| P1-01 catalog | `2831ff1` | Declared `[[providers]]` must resolve via the adapter registry (fail-closed, passthrough opt-in mirrors env rule); bindings install fresh per generation as frozen `provider_adapters`; spec account/environment refs validated. 5 tests fail first, then pass; packaging gate (`build` + clean-env wheel) ok |
| P1-02 lease | `33aa824` | `acquire_credential` releases the live lease if scope registration raises; store-failure rollback pinned by test. 2 fault-injection tests; 126 green. Legacy `_proxy` ordering noted as monolith-side residual, untouched |
| Full suite at `6d1da0c` | — | **1190 passed + 132 subtests, 0 failed**; `verify/run_all.py` 11/11 |

Still monolith-blocked (needs operator authorization): `execute_logical_request`
wiring behind the experiment switch in `_proxy` (implemented + socket-proven,
not yet called), live `_proxy`/`_forward` retirement after parity, TOML
catalog compilation, transport budget/commit wiring, quota end-to-end proofs,
shutdown/retirement. DONE since last review: `execute_logical_request`
implementation, `main()` composition root (Wave B), admin-body delegation.

### 1.1 What has been extracted (each step kept the suite green)

| # | Extracted | Now owned by | Size |
|---|-----------|--------------|------|
| S1 | `RequestLogEntry`, log-field bounding, body byte counter | `gateway/observability/logentry.py` | 203 |
| S2 | Accounted upstream reader (buffered bytes visible to the readiness poll) | `gateway/transport.py` | +301 |
| S3 | Streaming response writer + terminal classification + route-adapter resolution | `gateway/streaming.py` | +570 |
| S4 | Admission queue/log/withdraw coordination | `gateway/admission.py` | +125 |
| S5 | Logical-request lifecycle coordination | `gateway/lifecycle.py` | +121 |
| S6 | Credential resolution (env path + managed path) | `gateway/credentials/resolution.py` | 90 |
| S7 | Identity resolution + scope authorization | `gateway/security/identity.py` | +180 |
| S8 | Provider-adapter binding, readiness seeding, provider-health reporting | `gateway/providers/binding.py`, `gateway/observability/health.py` | +120 |

### 1.2 The extraction pattern

Each owner module exposes a **mixin class** that the handler inherits. The
mixin declares the host surface it needs (e.g. `config`, `headers`,
`_ctl()`, `principal_resolver`); the handler supplies it. This keeps the
extracted code free of any dependency on the HTTP handler, and it makes the
move byte-for-byte verifiable.

The handler's class declaration now reads:

```python
class GatewayHandler(AdmissionCoordinator, LifecycleCoordinator,
                     StreamResponseWriter, RequestIdentity,
                     ProviderHealthReporter, BaseHTTPRequestHandler):
```

### 1.3 Defects corrected AT THEIR OWNERS (not in the monolith)

These were previously attempted inside `fi_gateway.py` and were reverted when
the architectural correction arrived. They are now implemented in the module
that owns the behaviour:

| Defect | Owner | Status |
|---|---|---|
| P1-10 — a successful attempt counted twice in provider metrics | `gateway/observability/views.py` | **DONE** — `record_provider_result(..., attempt_id=..., phase=...)` is idempotent per attempt; `phase="headers"` counts an accepted-but-not-completed attempt separately from a success; `provider_health_view()` now exposes `requests` / `errors` / `accepted` |
| P1-04 — router disagreed with the gateway's scope semantics | `gateway/security/authorization.py` + `gateway/router/resolver.py` | **DONE** — one shared policy (`authorize_scope`, `allows_*_scope`, `scope_family_present`); a scope family with no grants is unrestricted, an explicit grant is always enforced |
| P0-02 — credential lease could leak on early returns | `gateway/credentials/manager.py` | **PARTIAL** — `CredentialLease` exists and is self-acquiring with an idempotent release, and `CredentialManager`'s public API is unchanged. **Not yet wired into the request path**: the handler still calls `acquire()`/`release()` directly, so the leak on early returns is still live |
| Test defect — self-contradictory provider-isolation assertions | `test_fi_gateway_provider_routing.py` | **DONE** — each destination is now checked against the *opposite* provider's key |
| Test defect — `provider_health_view()` omitted the counters it recorded | `gateway/observability/views.py` + the test | **DONE** |

### 1.4 Two integration errors found and fixed during extraction

1. **`RouteProviderConfigError` ownership.** It derived from `PrincipalError`
   (a security type) but was raised by `gateway/config.py`, which must not
   import `gateway.security`. It now exists in BOTH layers with distinct
   roles: `gateway.config.RouteProviderConfigError` (a `ValueError`, raised by
   config) and `gateway.security.auth.RouteProviderUnconfigured` (a
   `PrincipalError`, the translation at the request boundary). The request
   path catches both. The error code stays `gateway_configuration_error`.
2. **Missing globals after a move.** Moving `_send_stream_response` into
   `gateway/streaming.py` silently broke 44 tests because `time` and
   `_classify_terminal` were not resolvable in the new module. Both were
   moved with it. **Lesson for the next extraction: check the moved code's
   global names resolve in the destination module.** `build/architecture/extract.py`
   was written to make slices decorator-safe after this bit twice.

---

## 2. What still lives in the monolith

`fi_gateway.py` is 3241 lines. `GatewayHandler` is 2467 of them.

### 2.1 Remaining monolithic responsibilities

| Responsibility | Intended owner | Lines |
|---|---|---|
| `_proxy` — logical-request orchestration (accept/pin/authorize, target binding, credential, admission now delegated to the coordinator; retry loop + relay + settle still live) | `gateway/runtime/coordinator.py` | ~1431 |
| `_forward` — upstream transport execution | `gateway/transport.py` | 127 |
| `_read_body` | `gateway/transport.py` | 61 |
| `_outbound_auth_scheme`, `_route_adapter` | `gateway/providers/` | 56 |
| `_handle_reload` | `gateway/config.py` + `gateway/runtime/` | 105 |
| `_handle_status`, `_handle_liveness`, `_handle_readiness` | `gateway/observability/` + `gateway/runtime/` | 86 |
| `_select_route`, `_send_route_error`, `_is_proxy_path` | `gateway/config.py` + `gateway/runtime/` | 69 |
| `handle_one_request` (request-line + header deadline) | `gateway/runtime/http.py` | 77 |
| `main()`, `build_controllers()`, `_reload_config_from_env` | `gateway/runtime/composition.py` | 200 |
| `BoundedThreadingHTTPServer`, `WatchedLogFile` | `gateway/runtime/server.py`, `gateway/observability/` | 51 |
| `sanitize_unsupported_schema_patterns` | `gateway/usage.py` or a `gateway/transform.py` | 39 |
| `_guard_budget`, `_make_guard_bridge` | `gateway/guard.py` | 49 |
| `_validate_client_label`, `ClientIdentityError` | `gateway/security/` | 25 |

### 2.2 The `gateway/runtime/` package now exists (Waves A–D)

```
gateway/runtime/
  context.py       RuntimeGeneration (frozen mappings) + RequestPlan + RequestResources
  composition.py   build_runtime()/build_generation()/prepare+install_generation
  composition_helpers.py  controller construction
  coordinator.py   resolve_plan/resolve_execution/acquire_credential/check_budget/
                   record_attempt_usage/record_attempt_result/settle + note_attempt_dispatch
  http.py          HTTP verbs and error responses
  server.py        BoundedThreadingHTTPServer
```

`RequestResources` is the "one authoritative request context": it owns the
credential lease, budget reservation, admission ticket and transport handles
for exactly one logical request and releases each exactly once.

**Deliberately not yet cut over** (operator constraint: do not destabilise
the working monolith mid-migration): `RequestCoordinator`
accept/pin/authorize, executable-target binding, credential acquisition and
admission are wired into the live `_proxy()` (slices 1–4, behavior unchanged
underneath); `execute_logical_request()` is implemented and socket-proven
(`ed673e8`, `6d1da0c`) but not yet called by `_proxy()`. Cutover happens
behind a compatibility switch on operator approval, and only then is old
execution authority removed. The following residuals all require monolith
edits and are therefore deferred to that cutover: premature
`phase="completed"` at header receipt in `_proxy()`, `BufferedByteBudget`
wired into the live buffering path, `ResponseCommit` consolidation,
config-file `main()`, TOML catalog compilation, and request-driven
credential rotation.

### 2.3 Subsystems implemented but never executed by the live path

| Subsystem | Evidence | Consequence |
|---|---|---|
| `gateway/accounting/` (budgets, ledger, pricing) | `grep -c "gateway.accounting" fi_gateway.py` → **0** | P1-08: spending quotas are not period-based, because the accounting subsystem is not on the request path |
| `ProviderAdapter.send()` / `build_isolated_opener()` | referenced only inside `gateway/providers/base.py` | P1-02: adapters do not own live execution; the handler builds a bare `urllib.request.Request` |
| `Router.resolve()`'s `RoutingDecision` | resolved, then **discarded** | P1-01: the router can approve a target that never becomes the execution destination |
| `gateway/credentials/rotation.py` | not referenced from the live path | rotation exists as a package but is not driven by a request |

---

## 3. Module dependency rules (must not be broken)

* `gateway/config.py` **must not** import `gateway.security`. It duplicates
  the permission/quota vocabularies instead, by design.
* `gateway/security/authorization.py` is a LEAF (stdlib only). The router may
  import it; nothing may make it depend on a higher layer.
* `gateway/transport.py` must not import `gateway/lifecycle.py` (the
  lifecycle now imports the transport — the direction is one-way).
* `gateway/providers/base.py` must stay stdlib + `gateway.security.headers` +
  `gateway.usage` only.
* The shipped package must have **zero module-level third-party imports**.

---

## 4. Verification rules for every further step

1. The existing suite is the regression baseline: **1190 passed, 132 subtests** (at `6d1da0c`).
2. Each extraction must keep the suite green *and* add an integration test
   that exercises the **new** modular path, not the old monolithic one.
3. `python3 verify/run_all.py` must stay 11/11.
4. `git diff --check` must stay clean.
5. Moves must be byte-for-byte: verify the moved block is identical to the
   original (the `difflib` check used for S3).
6. Check the moved code's **global names resolve in the destination module**
   (the S3 lesson).
7. Keep the legacy name as an alias when an existing test imports it from
   `fi_gateway` (`_route_provider`, `_seed_health_providers`,
   `_bound_provider_adapter_from_env`, `_bounded_log_field`, …).

---

## 5. Verification command notes

The sandbox blocks socket creation, so every test that starts a mock upstream
needs the escalation:

```bash
cd /home/bamn/FI-gateway-release
python3 -m pytest -q                                    # 1190 passed, 132 subtests
python3 verify/run_all.py                               # 11/11 acceptance checks
git diff --check && git diff --cached --check            # clean
python3 -m build                                        # wheel + sdist
# clean-env wheel check: fresh venv, pip install dist/*.whl, import
# gateway.runtime.composition + gateway.accounting.service
```

---

## 6. Working-tree state

* Branch `feat/security-principal`, currently at `26df6ba`.
* Waves A–D are **committed** (`8aec91e`, `ddf0696`, `9239d11`, `533282c`),
  plus Re-review Wave 1+4+6 module-side (`377631f`), handoff refresh
  (`e9fb647`), and settlement-outcome/audit batch (`c17a6d9`).
  No push, merge or deployment has been performed.
* Full gate at `c17a6d9`: **1112 passed + 132 subtests**, `verify/run_all.py`
  11/11, diff checks clean, wheel builds, clean-env wheel import ok.
* Durable-liability batch (`6686845`): dispatch markers persist estimate
  + scope identities; `outstanding_liabilities()` on both ledgers;
  `BudgetGuard._outstanding_for` counts post-recovery UNCERTAIN rows;
  `RestartRecoveryTests` (crash retains / settled leaves none / scope
  matching / no-overwrite / completion replay). Declarative-router batch (`26df6ba`): TOML [[providers]]/[[accounts]]/
  [[models]] preserved as typed tuples; `declared_model_specs` fail-closed
  translation; per-generation ModelRegistry+Router (None when undeclared,
  never inherited). Full gate: **1122 passed
  + 132 subtests**, `verify/run_all.py` 11/11, wheel import ok.
Wave A corrective batch: P0-04/P0-05/P1-05/P0-03/P0-06 (bounded admin
reader, peek non-blocking guard, Mapping limits, policy-signature
rebuild, frozen install, no `__setattr__`). Full gate: **1140 passed
  + 132 subtests**, `verify/run_all.py` 11/11, wheel import ok.
* Settlement/audit batch summary: explicit `SettlementOutcome` from
  `AccountingService.settle()` (uncertainty retains liability, never silently
  zero); unified capacity function incl. liabilities; settlement
  derived-guard stale snapshot + additive-add_limit fixed; conflicting
  duplicate attempt IDs raise `IdempotencyConflictError` + audit sink;
  versioned `usage_detail` provenance round-trips restart; typed auth
  failures on both fail-closed paths (no UNAUTHORIZED sentinel).
* The 768 MB `fi-gateway-log.jsonl`, `build/`, `__pycache__` and `.env` are
  gitignored and were **not** staged.
* `build/architecture/RECOVERY-INVENTORY.md` holds the full ownership
  inventory, the extraction/recomposition graph, and the classification of
  every finding from the previous review (genuine defect vs integration gap).
  It is inside the gitignored `build/` tree, so it is a working document, not
  a committed artefact.

---

## 6b. Wave A corrective batch (2026-10-29, uncommitted → committed here)

P0-04 recursive freeze (`freeze_config` handles mappings/tuples/lists/sets;
installed policy is `FrozenGatewayConfig`, write-protected; caller candidate
never mutated, generation stamped on a frozen copy). P0-05 spend limits accept
`Mapping` with finite/nonnegative validation, zero=unlimited preserved,
malformed enforced limits rejected; client-only daily + multi-client/monthly
regression proofs. P1-05 accounting policy signature
(mode/budget/ledger-path/price-digest/limits) decides reuse vs rebuild with
hold/liability migration on the same ledger; `FI_GW_REQUIRE_PRICING` fails
only when required-but-missing; enforce requires durable ledger and denies
unquantified scopes until reconciled. P0-03 publication has no
`object.__setattr__`; `prepare_generation` takes a base-generation parameter.
P0-06: one authoritative bounded control-body reader in
`gateway/transport.py` (admin ceiling, deadline, framing, exact length;
negative/malformed/excessive/contradictory/stalled → typed 400/408/413);
`gateway/runtime/http.py` only serializes; live `_handle_reload` delegates
(mechanical, no execution-path change). Root cause fixed mid-wave:
`BufferedReader.peek()` issues a blocking raw read on an empty buffer, so a
stalled sender hung past the deadline — peek is now guarded by a temporary
non-blocking fd, and `read1` (single raw read max) replaces `read(n)`.
`test_gateway_runtime_reload_body.py`: 9 live reload-body proofs (incl.
stalled→408, generation unchanged). Full gate: **1140 passed + 132
subtests**, `verify/run_all.py` 11/11, diff checks clean, wheel builds and
imports in a clean env (includes `gateway.runtime`).

---
## 6c. Wave B entrypoint (P0-01/P0-03, uncommitted → committed here)

`main()` delegates to `build_runtime()` and mirrors the active generation
onto the handler via `publish_runtime_to_handler` (single boundary;
`gateway/runtime/composition.py`). Both reload paths (`_handle_reload`,
`_reload_config_from_env`) prepare/install through `Runtime` with the
observed generation as precondition; on success the installed manager
snapshot config becomes the generation config (one authoritative object,
stamped generation). Legacy-wired handlers adopt once via
`adopt_handler_runtime`; a swapped manager re-adopts instead of using a
stale runtime. `RuntimeGeneration` gains `lifecycle_v2`; handler gains
`runtime`/`accounting_service`/`uncertain_attempts` defaults (None today:
accounting mirror only, live path untouched). Behavior proof: default
deployments build identical bindings (parity test vs legacy builders);
live `fi_gateway.py --port` subprocess serves `/__fi_gateway_liveness`
200; concurrent reloads yield exactly one winner (others
`GenerationConflict`), failed candidates change nothing.
`test_gateway_runtime_entrypoint.py`: 7 passed. Full gate: **1147 passed
+ 132 subtests**, `verify/run_all.py` 11/11, wheel clean-env import ok.

---

## 6d. Wave C coordinator integration (slices 1–4 + attempt loop + live proofs)

Slices 1–3 (`55fd1d0`, `f3c08fd`, `263de51`): `_proxy` delegates
accept/pin/authorize, executable-target binding, and target-bound credential
lease-into-scope through `RequestCoordinator`; response behavior unchanged.
Slice 4 (`8e942f6`): admission delegated via `acquire_admission` with the
exact legacy status/code/message mapping as frozen `AdmissionRejection`
(+ `map_admission_rejection` pure function; 26 context tests).
Core (`ed673e8`): `execute_logical_request` — lifecycle-owned attempt loop
over adapter `execute_attempt`, `decide_after_failure` per retry,
UNKNOWN→UNCERTAIN never replayed, truncated 200 fails, `retry_wait`
spacing (FLOW Retry Discipline), budget settles on every exit, failed-only
waste marking (a test-caught semantic fix); 13 injected-execute tests in
`test_gateway_runtime_execute.py`. Live proof (`6d1da0c`): real local
upstream + real adapter through the coordinator loop in
`test_gateway_runtime_execute_live.py` (6 passed: 200/one-hit,
429→retry→200, 500 budget exhaustion, 401 unretried, truncated SSE
UNCERTAIN without replay, full SSE completes). NOT wired into `_proxy`:
cutover behind the experiment switch needs operator approval. Full gate at
`6d1da0c`: **1190 passed + 132 subtests**, `verify/run_all.py` 11/11.

---
## 7. Recommended next steps, in order

1. **S9** — **DONE (Wave A).** `gateway/runtime/` exists with `context.py`,
   `composition.py`, `composition_helpers.py`, `coordinator.py`, `http.py`,
   `server.py`. `fi_gateway.py` re-exports the runtime owners; `main()`
   startup sequencing stays in the launcher until the cutover.
2. **S10** — **Stages wired (slices 1–4); loop implemented + socket-proven;
   _proxy wiring PENDING approval.** `execute_logical_request()` is
   implemented (`ed673e8`) and proven over real sockets (`6d1da0c`), but
   nothing in `_proxy` calls it yet. Next on operator approval: wire it
   behind the compatibility switch, prove parity against the legacy path
   (incl. FreeInference error/retry semantics), then remove old execution
   authority.
3. **S11** — **DONE (Wave B).** `acquire_credential()` leases the executable
   target's credential and registers it with `RequestResources` immediately.
4. **S12** — **DONE (Wave B).** `resolve_execution()` accepts the router's
   authorized `RouteTarget` or returns a typed routing failure; spend and
   credential both follow the executable target.
5. **S13** — **DONE (Wave C)** module-side (`execute_attempt` + fail-closed
   auth-scheme). Live `_forward()` cutover rides with S10.
6. **S14** — **DONE (Wave D)** module-side (service construction, lifecycle,
   UNCERTAIN recovery, coordinator preflight/record/settle). Live `_proxy()`
   wiring rides with S10.
7. **S15** — **DONE (Wave A).** Frozen `RuntimeGeneration`, atomic
   `install_generation` as the only publication API.
8. **S16** — **PARTIAL.** Durable ledger + lifecycle recovery DONE (Wave D).
   Still deferred (all need monolith edits at cutover): buffered-byte
   ceiling in the live path, `ResponseCommit` consolidation, bounded admin
   body reader unification, TOML catalog compilation, config-file `main()`.
9. **S17** — **PENDING cutover + launcher reduction.** Packaging already
   lists `gateway.runtime` explicitly and the clean-env wheel check passes.
   Final acceptance (S10 parity run) must prove the recomposed runtime
   satisfies multi-provider routing, credential isolation,
   admission/release accounting, retries, streaming, cancellation, config
   reload and telemetry with no hidden dependency on the former monolith.
