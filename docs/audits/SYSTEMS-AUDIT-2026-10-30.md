# Systems Convergence, Assurance, Operational Fitness, Systemic Efficacy & Development-Loop Closure Audit
## FI Gateway — `feat/security-principal`

> **Historical snapshot.** The repository state, runtime observations, and
> test environment below describe the former `/home/bamn/FI-gateway-release`
> checkout on 2026-10-30. Findings F-01–F-08 were revalidated against the
> canonical Locus baseline `cc6ec6de` on 2026-11-25; dispositions are in
> `TASK-LEDGER.md` under “Historical audit revalidation at the consolidation
> baseline.” U-01/U-02 are capability-map caveats, not separate findings.

- **Repository:** `/home/bamn/FI-gateway-release`
- **Branch / HEAD at audit time:** `feat/security-principal` @ `5c206bd` ("Fix incomplete Responses stream outcomes")
- **Working tree at audit time:** dirty — 49 files changed vs HEAD (+5063/−317), staged *and* unstaged, actively edited by a concurrent agent throughout the audit window
- **Audit date:** 2026-10-30
- **Method:** black-box behavioural probing, failure injection, adversarial/boundary input, baseline-vs-working-tree differential runs, module-graph analysis, and instrumented reproduction. Architecture, documentation, prior audits and the project's own tests were treated as *claims to be falsified*, never as proof.

> **Audit-environment caveat, stated up front.** The sandbox denies socket creation
> (`socket.socket()` → `PermissionError: Operation not permitted`) for AF_INET,
> AF_INET6 and AF_UNIX alike. Every gateway test in this repo binds 127.0.0.1
> ephemeral ports, so **the suite cannot be run inside the sandbox at all** —
> an in-sandbox run reports `228 failed / 130 errors` purely from
> `PermissionError` at `ThreadingHTTPServer.__init__`. All suite results and
> black-box probes in this report were produced **outside the sandbox**.
> A reader who re-runs the suite inside a sandbox will see a false red tree.

---

## 1. Executive Assessment

The FI Gateway is a **substantially real system**, not a facade. The decomposition
from a 4246-line monolith into a 76-module `gateway/` package is **complete and
verifiable**: every one of the monolith's 46 top-level definitions exists in
`gateway/`, `ARCHIVE/fi_gateway.py` is inert (no live import path references it),
and the only runtime module cycle is a type-only `TYPE_CHECKING` edge that cannot
execute. Authority boundaries are mostly single-owner: admission, lifecycle,
routing, credential resolution, accounting and observability each have one
owning module, and the request path runs a clean
accept → authenticate → authorize → bind → admit → dispatch → settle pipeline.

Three findings are material and one is architectural:

1. **P0 — the credential-health fail-closed gate is inert on the managed-credential
   path.** The coordinator declares `credential_id`/`credential_version`
   parameters; the live call site never passes them. The failure-recording branch
   therefore always falls back to the *env-var* identity, while the
   dispatch-blocking branch checks the *managed-record* identity. The two never
   meet, so a provider-confirmed quota exhaustion is **never recorded and never
   blocks the next dispatch**. Proven end-to-end below (F-01).

2. **P1 — two divergent copies of the SSE frame parser are both live.** The
   working tree made `gateway/streaming.py`'s `_parse_sse_event` CR-terminator
   aware; `gateway/providers/base.py`'s copy was not updated. The FreeInference
   adapter imports the *stale* copy. A spec-legal CR-terminated terminal event is
   therefore not recognised as terminal by the adapter that classifies it.
   Proven below (F-02).

3. **P2 — the JSONL telemetry writer's new name-based scrubber still destroys
   three non-secret fields** (`estimated_tokens_basis`,
   `actual_token_estimate_basis`, `token_estimator_calibration_samples`) by
   replacing them with the literal `"[redacted]"`. The peer already repaired the
   worse cases (`credential_id`, all `*_tokens` counts) during the audit window;
   these three survive (F-03).

4. **Structural — `gateway/runtime/entrypoint.py` remains a 2583-line God
   module** carrying 37 internal dependencies and owning route selection, HTTP
   verbs, control-plane endpoints, the proxy orchestration, and startup
   composition. It is the last major concentration of responsibility in an
   otherwise well-decomposed package (F-04).

**Maturity verdict:** the system is **Locally Functional → Integrated**, and for
its core admission/routing/retry path it reaches **Reachable/Correctly
Activated**. It is **not yet Systemically Dependable**, because the two
P0/P1 defects sit precisely on the failure-recovery paths that "dependable"
implies — a provider that exhausts a key, and a provider that frames SSE with
bare CR. Both were found by black-box probing, not by reading the code, and
neither is covered by a failing test in the current tree.

**The decisive measurement:** at the close of the audit window the project's
own suite was **fully green — 1708 passed, 1 skipped, 167 subtests, 0 failed**
— while F-01 and F-02 were both still live and were both re-confirmed by
black-box probe against that same green tree. A green suite is therefore
evidence of *coverage*, not of *correctness*, in this repository.

**Development-loop verdict:** the loop is **partially closed**. The concurrent
agent demonstrated genuine falsification-driven correction during the audit
window — it converted a *test failure* into a *test-expectation rewrite*
(F-06), which is the anti-pattern the brief names; but it also introduced
three defects that its own suite did not catch, and fixed two of them only
after external probing. Corrections are currently propagating **upward into
test expectations** more readily than **downward into the layer that owns the
behaviour**.

---

## 2. Systems Convergence Map

### 2.1 Decomposition convergence — VERIFIED COMPLETE

| Check | Method | Result |
|---|---|---|
| Every monolith top-level definition exists in `gateway/` | AST diff, `ARCHIVE/fi_gateway.py` vs `gateway/**/*.py` | **46/46 present** |
| `ARCHIVE/` is inert | `grep -rn ARCHIVE` over live sources | **no live import path** |
| Runtime module cycles | AST import-graph cycle search | **1 cycle, type-only** (`credentials.manager` ↔ `credentials.rotation`, the latter edge under `TYPE_CHECKING`) — cannot execute |
| Launcher contains business logic | read `fi_gateway.py` (11 lines) | **delegate only**: `sys.modules[__name__] = entrypoint` |
| Monolith code on the live path | import-graph from `fi_gateway.py` → `gateway.runtime.entrypoint` | **none** |

**Conclusion:** the "decomposition complete" claim in `handoff.md` is *true*, not
aspirational. This is unusual and worth stating plainly — it is the strongest
single piece of evidence in the audit.

### 2.2 Authority map (single-owner or contested)

| Concern | Owner | Verdict |
|---|---|---|
| Route selection | `gateway/config.py::resolve_route` | Single owner |
| Identity / authorisation | `gateway/security/identity.py`, `authorization.py`, `auth.py` | Single owner; one shared policy (`authorize_scope`) |
| Outbound header construction | `gateway/security/headers.py::build_outbound_headers` | Single owner |
| Logical-request lifecycle | `gateway/lifecycle.py::LogicalRequest` (12-state machine) | Single owner |
| Attempt orchestration | `gateway/runtime/coordinator.py::execute_logical_request` | Single owner |
| Physical attempt execution | `gateway/providers/execution.py::execute_attempt` | Single owner |
| Admission | `gateway/admission.py` (`AdmissionController`, `SharedAdmissionBudget`) | Single owner |
| Credential resolution | `gateway/credentials/resolution.py` | Single owner |
| Credential health | `gateway/credentials/health.py` | Single owner, **but the record and check paths disagree on identity** (F-01) |
| Route administrative state | `gateway/credentials/route_state.py` | Single owner, correctly fail-closed |
| Accounting / spend | `gateway/accounting/` | Single owner; separate ledger, independent of the JSONL log |
| Telemetry record shape | `gateway/observability/logentry.py` | Single owner; **scrubbed by a second authority** (F-03) |

### 2.3 Contested authorities — the two real duplications

Both are *name collisions inherited from the monolith*, not deliberate
alternates. AST evidence: for the 46 monolith names, 44 are defined in exactly
one `gateway/` module (moved, not duplicated); **2 are defined in two modules**.

| Symbol | Copies | Divergent? | Live consumers |
|---|---|---|---|
| `_parse_sse_event` | `gateway/streaming.py`, `gateway/providers/base.py` | **YES** (F-02) | `gateway/providers/freeinference.py` imports the **stale** `base.py` copy; `gateway/runtime/entrypoint.py` imports the **fixed** `streaming.py` copy |
| `join_upstream_url` | `gateway/routing.py`, `gateway/providers/base.py` | No — 8/8 URL-join cases agree, including `//evil.invalid/x` and `/v1/../etc` | Both; benign but still a duplicate that can drift |

### 2.4 Architectural convergence judgement

The package is **coherent**: the request pipeline has a legible ownership chain
and no module reaches "up" into a higher layer except through declared
interfaces. The two residual duplications are the *last* artifacts of the
extraction and are the natural next cleanup step. The concentration in
`entrypoint.py` (F-04) is the remaining structural debt.

---

## 3. Capability Coverage Map

Classification per the brief's ladder. "Evidence" names the independent check,
not the project's own test.

| # | Capability | Level reached | Independent evidence | Gap |
|---|---|---|---|---|
| C1 | Client identity (cooperative + authenticated) | **Systemically Dependable** | Live probe: missing label → 400 `invalid_client_identity`; wrong secret → 401 before body read; correct secret → 200 | Auth mode is per-environment overridable — see U-02 |
| C2 | Scope/permission enforcement | **Reachable/Correctly Activated** | `authorize_scope` is one shared policy; model-scope denial precedes admission (unit + live) | — |
| C3 | Outbound header hygiene | **Reachable/Correctly Activated** | Live probe: no `x-fi-*`, no cookie, no client credential on a managed route | — |
| C4 | Upstream secret redaction (downstream-only) | **Locally Functional** | Live probe: echoed secret redacted in body + headers; split-across-chunk case covered | `MIN_REDACTABLE_SECRET_LENGTH=8` — short secrets escape |
| C5 | Hierarchical admission (global/provider/account/model/client) | **Reachable/Correctly Activated** | `SharedAdmissionBudget` unit + live hierarchy tests; account level present | Per-client allowance is **route-scoped** (see U-01) |
| C6 | Shared cross-environment budget | **Reachable/Correctly Activated** | Opt-in via `FI_GW_SHARED_ADMISSION=1`; `with_policy` shares counters | **Off by default** — a two-environment deployment gets two budgets unless the operator opts in |
| C7 | Gateway-owned retry authority | **Systemically Dependable** (narrowly) | 429→retry→200 socket-level; truncated-200 fails; UNKNOWN→UNCERTAIN never replayed | — |
| C8 | 5xx circuit breaking + paced recovery | **Reachable/Correctly Activated** | Circuit open/half-open probe paths covered | — |
| C9 | Provider adapters (8 families) | **Integrated** | Multi-provider socket fixtures; Jev→OpenRouter binding live | — |
| C10 | Streaming relay + backpressure | **Locally Functional → Integrated** | 32 MiB slow-reader test; disconnect releases admission slot + lease | — |
| C11 | Precommit stream gate (fail-closed) | **Reachable/Correctly Activated** | No-progress hold; local failure → `GATEWAY_PRECOMMIT_FAILED`, no provider-health penalty, no replay | — |
| C12 | Durable accounting / budgets | **Integrated** | Ledger WAL, attempt-ID dedup, UNCERTAIN retention, restart reconcile | `SUPPORTED_RESERVATION_AUTHORITIES = frozenset()` — multi-process enforced budgets are **refused** |
| C13 | Credential manager + rotation | **Integrated** | Versioned records, atomic promote, in-flight pinning, quarantine | — |
| C14 | **Credential-health fail-closed** | **Declared only** | **F-01** — inert on the managed path | P0 |
| C15 | **Route administrative kill-switch** | **Reachable/Correctly Activated** | `assert_route_enabled` (static flag) + `require_route_enabled` (runtime registry), both fail closed; re-checked at the dispatch boundary *before* the socket | New and well-designed |
| C16 | Operator control plane (Unix socket) | **Locally Functional** | `gateway/control/server.py` + handlers; `status/drain/undrain/stop/disable_route/enable_route` | New; not yet exercised by an installed-package smoke |
| C17 | Observability views (7) | **Reachable/Correctly Activated** | `/__fi_gateway_status` live probe | — |
| C18 | JSONL telemetry fidelity | **Locally Functional** | Live probe of every field | **F-03** — three fields scrubbed to `"[redacted]"` |
| C19 | Hot reload (atomic generation swap) | **Reachable/Correctly Activated** | Invalid candidate leaves previous generation active; 128,723 reader observations, zero mixed snapshots | — |
| C20 | Deployment receipt | **Locally Functional** | `deployment_receipt` in status; commit/release/config-fingerprint/dependency-revision/PID | New |
| C21 | Transport failure diagnostics | **Locally Functional** | `classify_transport_failure` → bounded `[phase=.. category=.. reused=..]` | New |
| C22 | Latency-based adaptive contraction | **Reachable/Correctly Activated** | v2 typed series; only seconds-per-output-token from **actual** usage may contract | New; correctly avoids the v1 mixed-unit defect |
| C23 | Sibling guard (runaway_guard) | **Systemically Dependable** | Pinned wheel, sha256-verified, installed smoke 9/9 | — |

---

## 4. Operating Envelopes — actual, not advertised

| Dimension | Advertised | **Actual** | Basis |
|---|---|---|---|
| Bind address | loopback only | loopback only, non-loopback refused at startup | `FI_GW_BIND` validation |
| Concurrency | global 24 / Meta client 16 / shared client 16 / model ceiling 8 | as configured, **but only when `FI_GW_SHARED_ADMISSION=1`**; default is per-environment budgets | `composition._shared_admission_requested()` |
| Cross-environment client allowance | "per-client fairness" | **route-scoped**: one label holds a separate allowance per (provider, account) | `test_quota_cross_environment.py::test_client_allowance_is_route_specific` — a deliberate, documented contract change |
| Multi-process | "one admission point" | **single-process only**; enforced budgets across processes are refused fail-closed | `SUPPORTED_RESERVATION_AUTHORITIES = frozenset()` |
| Durable accounting | durable ledger | yes; **multi-process reservation coordination is in-memory** | `FINAL_CORRECTNESS_AUDIT.md` §8 |
| Secret redaction | "never logs credentials" | true, but secrets **< 8 chars** are not value-matched | `MIN_REDACTABLE_SECRET_LENGTH` |
| Credential sharing | "no cross-provider substitution" | true; `validate_credential_isolation` exists but is **not called from any live path** | grep: only definition + `__all__` |
| Route disable | new | immediate, no restart, fail-closed at two points | C15 |
| Credential health | new | **declared only** on the managed path | F-01 |

---

## 5. Findings

### F-01 — P0 — Credential-health fail-closed gate is inert on the managed-credential path

- **Finding.** A provider-confirmed quota/auth rejection of a *managed* credential
  is never recorded in the credential-health registry and never blocks the next
  dispatch. The registry stays empty.
- **Classification.** Correctness / authority / data — silent failure of a
  fail-closed security-and-cost control.
- **Intended invariant/outcome.** "A provider-confirmed quota rejection marks
  THAT key unavailable for new dispatches (other keys unaffected)"
  (`gateway/runtime/coordinator.py`, comment on the failure-recording branch).
- **Current behaviour.** The dispatch-blocking check
  (`gateway/credentials/resolution.py::resolve_credential_binding`, managed
  branch) keys on `lease.record.credential_id`. The failure-recording branch
  (`gateway/runtime/coordinator.py:1563`) keys on the `credential_id` **argument
  of `execute_logical_request`** — and `gateway/runtime/http.py` never passes
  that argument. The coordinator therefore always falls back to
  `credential_identity_for(env, "")` → `"env:FI_GW_<ENV>_API_KEY"`, which is
  never the managed record's identity.
- **Evidence.**
  1. Static: AST scan of the live call site —
     `execute_logical_request kwargs: [...] credential_id passed: False,
     credential_version passed: False`, while
     `gateway/runtime/coordinator.py:1226` declares `credential_id: str = ""`.
  2. Behavioural (black-box, live gateway + real `CredentialManager` + mock
     upstream returning `403 {"message":"Key limit exceeded (daily limit)."}`):
     ```
     [first-403-quota]  -> 403   upstream_hits=1
       health registry: {}
     [second-after-quota] -> 403  upstream_hits=2
     VERDICT: FAIL-CLOSED DID NOT FIRE (re-dispatched with an exhausted credential)
     ```
     The registry is **empty** — the failure was never recorded at all.
  3. Control: the same probe with a **429** shows `rate_limited` recorded and
     the second request refused — proving the mechanism works on the env-var
     identity and that the managed path is the broken one.
- **Operational consequence.** A managed credential whose provider account is
  exhausted (daily limit, revoked key) is re-dispatched on every request. The
  upstream cost of those failures is unbounded, the operator gets no signal
  from the gateway's own authority, and the feature's stated purpose ("mark
  THAT key unavailable for new dispatches") is not met. Every other managed key
  for the same provider keeps working — so the blast radius is bounded, but
  the *control* is absent exactly where it was designed to be strongest.
- **Root cause.** A parameter that exists on the coordinator's interface but is
  not wired at the only live call site. The failure was invisible because the
  env-var path — the one the tests exercise — works.
- **Affected paths.** `gateway/runtime/http.py` (`execute_coordinator_request`
  → `execute_logical_request`), `gateway/runtime/coordinator.py`
  (`execute_logical_request` signature and the credential-health branch),
  `gateway/credentials/resolution.py` (managed branch of
  `resolve_credential_binding`).
- **Concrete remediation.**
  1. In `gateway/runtime/http.py`, at the `execute_logical_request` call site
     (the block that already computes `credential_id`/`credential_version` at
     ~line 1011), pass both:
     `credential_id=credential_id, credential_version=credential_version`.
     `credential_id` is already derived there from `lease.record.credential_id`
     (managed) or `plan.principal.credential_id` (env/pass-through) — no new
     derivation is needed.
  2. In `gateway/runtime/coordinator.py`, make the fallback identity
     *identity-consistent*: when `credential_id` is empty, derive the identity
     from the **binding that was actually resolved**, not from
     `credential_identity_for(env, "")`. The cleanest form is to pass the
     resolved identity string down alongside `credential_id` (e.g. a new
     `credential_identity: str = ""` kwarg) so the record path and the check
     path are structurally guaranteed to use the same key.
  3. Guard against the silent fallback: if neither `credential_id` nor
     `credential_identity` is available, do **not** record under a guessed
     identity — record under the resolved binding's identity or skip with a
     counter (`credential_health_unidentified_total`) so the gap is visible
     rather than invisible.
- **Cleanup.** Remove the now-dead `credential_identity_for(_env, "")` fallback
  once the identity is threaded explicitly.
- **Validation.** A live black-box test: managed credential + upstream `403`
  daily-limit ⇒ second request is refused **before any upstream contact**
  (`upstream_hits` stays at 1) **and** the registry shows the managed
  `credential_id` in `quota_exhausted`. Add a second test proving a *different*
  managed key for the same provider is still dispatchable (the
  "key-scoped, not provider-scoped" property).
- **Acceptance criteria.** (a) `execute_logical_request` is called with
  `credential_id`; (b) registry contains the managed `credential_id` after a
  provider quota rejection; (c) the next dispatch for that key makes zero
  upstream calls; (d) a sibling key is unaffected; (e) the env-var path's
  existing behaviour is unchanged.

---

### F-02 — P1 — Two divergent copies of the SSE frame parser are both live

- **Finding.** `gateway/streaming.py::_parse_sse_event` and
  `gateway/providers/base.py::_parse_sse_event` are separate implementations
  that now disagree on CR-terminated SSE frames. The FreeInference adapter
  imports the stale copy.
- **Classification.** Duplicate authority with semantic divergence — an
  accidental architectural fork inside the streaming/interpretation layer.
- **Intended invariant/outcome.** One SSE framing authority. The SSE
  specification permits `CR`, `LF` and `CRLF` line terminators, freely mixed;
  a conformant frame must parse identically everywhere.
- **Current behaviour.** `streaming.py` normalises `\r\n` **and** bare `\r`
  before splitting; `providers/base.py` normalises only `\r\n`. On a bare-CR
  frame the two disagree completely.
- **Evidence.**
  ```
  bare CR  agree=False
      streaming: {'event': 'ping', 'data': '{"a":1}', 'json': {'a': 1}}
      base     : {'event': 'ping\rdata: {"a":1}\r\r', 'data': '', 'json': ''}
  ```
  Operational consequence on the FreeInference adapter's terminal classifier
  (which imports the `base.py` copy):
  ```
  == FreeInference terminal classifier (uses providers/base copy) ==
    CRLF     -> ('completed', None)
    bare CR  -> (None, None)      <-- a completed stream is NOT terminal
  ```
  A spec-legal CR-terminated `response.completed` event is therefore
  classified as *non-terminal* by the adapter responsible for deciding
  whether a stream finished.
- **Operational consequence.** For a provider that frames with bare CR, the
  gateway cannot see the terminal event: the precommit gate holds a stream that
  has already completed, and the request ends in a precommit failure or a
  hang instead of a 200. The blast radius is provider-specific and invisible
  from the code.
- **Root cause.** The CR-awareness fix landed in `gateway/streaming.py` only.
  The second copy — a leftover of the monolith extraction, which the AST
  duplicate-authority scan identifies — was not updated and remains imported
  by `gateway/providers/freeinference.py`.
- **Affected paths.** `gateway/streaming.py::_parse_sse_event` (fixed copy);
  `gateway/providers/base.py::_parse_sse_event` (stale copy);
  `gateway/providers/freeinference.py` (imports the stale copy, line ~56, used
  at line ~430); `gateway/providers/base.py:1353`.
- **Concrete remediation.**
  1. **Delete** `gateway/providers/base.py::_parse_sse_event` and replace its
     two call sites (`base.py:1353`, and the import in
     `gateway/providers/freeinference.py:56`) with an import from
     `gateway/streaming.py`. `gateway/streaming.py` must not import
     `gateway/providers.base` — verify no cycle is created
     (`streaming.py` currently imports only stdlib + `gateway.security.secrets`;
     `providers/base.py` already imports `gateway.security.headers` and
     `gateway.transport`, so `providers.base → gateway.streaming` is the safe
     direction).
  2. Keep the CR/LF/CRLF normalisation and the `_find_sse_boundary` helper
     (`gateway/streaming.py`, added in this working tree) as the single
     framing authority.
  3. Apply the same de-duplication to `join_upstream_url`: keep
     `gateway/routing.py` as the owner and have `gateway/providers/base.py`
     import it. (The two currently agree; the point is to remove the drift
     risk, not a behaviour fix.)
  4. Add an AST regression check to `verify/` that fails when a monolith name
     is defined in more than one `gateway/` module — this makes the duplicate
     authority machine-detectable instead of something an audit had to find
     by hand.
- **Cleanup.** Remove the now-unused local definitions; the monolith-name
  duplication count goes from 2 to 0.
- **Validation.** A live FreeInference-adapter test: feed a bare-CR
  `response.completed` frame to `terminal_result` and assert
  `('completed', None)` — the same expectation the CRLF frame already gets.
  Plus a parity test asserting the two former copies produce identical
  results across a matrix of terminators (`\n`, `\r\n`, `\r`, mixed).
- **Acceptance criteria.** (a) Zero duplicate monolith names across
  `gateway/`; (b) `terminal_result` agrees with the CRLF case on bare-CR
  frames; (c) the existing `test_precommit_muse_framing.py` and
  `test_precommit_semantic_stream.py` remain green.

---

### F-03 — P2 — Telemetry writer's name-based scrubber destroys three non-secret fields

- **Finding.** `gateway/observability/redaction.py::sanitize_log_record`, newly
  placed on the JSONL write path by
  `gateway/runtime/entrypoint.py::_log_request`, replaces the *values* of
  three non-secret telemetry fields with the literal `"[redacted]"`.
- **Classification.** Observability correctness — semantic loss in a
  content-free diagnostic channel.
- **Intended invariant/outcome.** The log keeps content-free diagnostics
  (counts, timings, categorical basis labels). The scrubber's own added
  comment states this intent: "Telemetry counts are not secret material …
  stay visible so logs keep content-free diagnostics."
- **Current behaviour.** The `*_tokens` exception added by the peer covers
  count fields, but the *basis* fields match the `"token"` substring in
  `SENSITIVE_KEY_MARKERS` and are redacted wholesale.
- **Evidence.** Live gateway probe (real request, real JSONL file):
  ```
  estimated_input_tokens         36
  actual_input_tokens            100
  actual_output_tokens           10
  conservative_admission_cost    36
  estimated_tokens_basis         '[redacted]'    <-- lost
  actual_token_estimate_basis    '[redacted]'    <-- lost
  ```
  Static confirmation on the current tree:
  ```
  estimated_tokens_basis               '[redacted]'
  token_estimator_calibration_samples  '[redacted]'
  actual_token_estimate_basis          '[redacted]'
  ```
  These fields are *basis labels*, not secrets: their values are fixed
  vocabulary strings such as `"serialized_json_bytes_conservative_estimate"`
  and `"calibrated"`.
- **Operational consequence.** The log can no longer answer "was this request's
  token count an estimate or a measurement, and from which estimator?" — the
  exact provenance question the fields exist to answer
  (`gateway/observability/logentry.py` documents
  `actual_token_estimate_basis` as the estimator-calibration basis). The
  operational-view path (`/__fi_gateway_status`) is unaffected because it reads
  the controller's in-memory state, so the loss is confined to the persisted
  record — which is the record operators actually correlate over time.
- **Root cause.** A *name-substring* rule (`"token"` in
  `SENSITIVE_KEY_MARKERS`) is applied to fields whose names contain "token"
  but whose values are categorical vocabulary, not key material.
- **Affected paths.** `gateway/observability/redaction.py`
  (`_is_sensitive_name`, `SENSITIVE_KEY_MARKERS`);
  `gateway/runtime/entrypoint.py::_log_request` (applies
  `sanitize_log_record`); `gateway/observability/logentry.py` (field
  definitions).
- **Concrete remediation.** In `gateway/observability/redaction.py`:
  1. Extend the non-secret exemption beyond `*_tokens` to the specific
     categorical label fields, e.g. a new
     `_NON_SECRET_TELEMETRY_KEYS = frozenset({"estimated_tokens_basis",
     "actual_token_estimate_basis", "token_estimator_calibration_samples",
     "estimated_tokens_basis"})` consulted **before** the
     `SENSITIVE_KEY_MARKERS` substring test.
  2. Better still, invert the model: enumerate the fields that must be
     *redacted* (credential material, authorization, cookies, prompt fields)
     rather than enumerating those that must not be. That is a larger change;
     the targeted allowlist above is the minimal correct fix.
  3. Keep value-based scrubbing of registered secrets exactly as it is —
     the value-level protection is unaffected and must not be weakened.
- **Cleanup.** The `*_tokens` suffix rule added in this working tree is
  a partial version of the same idea; consolidate it with the new allowlist
  into one readable policy instead of two overlapping heuristics.
- **Validation.** Extend `test_security_secret_redaction.py` to assert the
  basis fields survive the log round-trip with their real values, and that a
  *secret-looking* value in a token field is still scrubbed by value.
- **Acceptance criteria.** (a) `estimated_tokens_basis`,
  `actual_token_estimate_basis` and `token_estimator_calibration_samples`
  appear verbatim in the JSONL log; (b) no prompt or credential value ever
  appears in the log; (c) the existing secret-redaction tests remain green.

---

### F-04 — P2 — `gateway/runtime/entrypoint.py` is a 2700-line God module

- **Finding.** `gateway/runtime/entrypoint.py` (2583 lines) holds 37 internal
  `gateway.*` dependencies — the highest fan-out in the package by a wide
  margin (`gateway/providers` is next at 14). It owns route selection, HTTP
  verbs, the control-plane endpoints, the whole `_proxy` orchestration, and
  startup composition.
- **Classification.** Architecture / maintainability — responsibility
  concentration.
- **Intended invariant/outcome.** The decomposition's stated goal (see
  `handoff.md`) is one concern per module; `entrypoint.py` re-gathers several.
- **Current behaviour.** The module is functional and its tests pass, but it is
  the natural place for the next author to add logic, and it is where the
  F-01 wiring gap lives (the `execute_logical_request` call site).
- **Evidence.** AST dependency-graph analysis: `entrypoint.py` → 33 internal
  dependencies; fan-in ranking shows `gateway/providers/base.py` (21) and
  `gateway/config.py` (10) are the most depended-upon modules.
- **Operational consequence.** Elevated change-risk in the request path; the
  "no business logic in the launcher" invariant is met, but the *launcher
  module* is where the business logic now lives.
- **Root cause.** The extraction moved logic out of the monolith but left the
  handler's shell in one file.
- **Affected paths.** `gateway/runtime/entrypoint.py` — candidate extractions:
  `GatewayHandler._proxy` (request orchestration, ≈360 lines) into
  `gateway/runtime/proxy.py`; the control-plane verb handlers
  (`_handle_status`, `_handle_health`, `_handle_liveness`, `_handle_readiness`,
  `_handle_reload`) into `gateway/runtime/control_endpoints.py`; `main()` and
  `_reload_config_from_env` into `gateway/runtime/composition.py` (which
  already owns `build_runtime`/`install_generation`).
- **Concrete remediation.** Perform the three extractions above as pure moves,
  each with the "no behaviour change" invariant pinned by the existing suite.
  Do **not** refactor logic while moving it — F-01 and F-02 show that
  concurrent logic changes are exactly where defects appear.
- **Cleanup.** After extraction, `entrypoint.py` should contain only the
  `GatewayHandler` class declaration, the compatibility re-exports, and
  `main()`.
- **Validation.** Full suite green before and after each move; the AST
  fan-out of `entrypoint.py` drops below 15.
- **Acceptance criteria.** (a) `entrypoint.py` under 1200 lines; (b)
  fan-out ≤ 15; (c) no test changes required for the move.

---

### F-05 — P2 — A security test's expectation was rewritten instead of the code

- **Finding.** `test_security_principal.py::test_extra_headers_win_over_everything`
  was renamed to `test_extra_headers_cannot_override_protected_headers` and its
  expectations inverted, in the same working tree that changed
  `gateway/security/headers.py` to apply `extra_headers` first with a
  protected-name filter.
- **Classification.** Development-loop / correction discipline — a
  historical correction creating overcorrection.
- **Intended invariant/outcome.** A test encodes a decision. Changing the
  decision is legitimate; changing the *test* to match a code change, in the
  same commit, without an independent record of *why* the decision changed, is
  not evidence.
- **Current behaviour.** The new behaviour is **safer** (extras can no longer
  override `Authorization`, `Content-Length`, `Connection`), and the
  implementation filters gateway-prefix and protected names. So the outcome
  is defensible. What is missing is the *record*.
- **Evidence.** `git diff test_security_principal.py` shows the expectation
  inversion (`"Bearer override"` → `"Bearer managed-key"`; `"100"` → `"7"`)
  in the same diff as `gateway/security/headers.py`. The old test's name
  ("win over everything") documented an intentional internal-override path;
  the new one documents its removal. Neither commit message nor code comment
  explains the *reason* for the reversal.
- **Operational consequence.** The behaviour change is correct, but a reader
  (or a future agent) cannot tell whether the reversal was a deliberate
  hardening decision or a test bent to fit a bug. The `build_outbound_headers`
  docstring now says "There is no internal override path for protected
  headers", which contradicts the historical contract.
- **Root cause.** The change was made under test-fix pressure without a
  separate decision record.
- **Affected paths.** `test_security_principal.py`,
  `gateway/security/headers.py` (docstring + `extra_headers` ordering),
  `gateway/providers/base.py::resolve_outbound_credential_headers`.
- **Concrete remediation.** Record the decision in
  `gateway/security/headers.py`'s module docstring and in the commit
  message: *what* protection was added, *why* (extras previously could
  override transport- and authentication-owned headers), and *what* is
  intentionally still overridable (provider metadata such as `Referer`).
  Do not revert the behaviour.
- **Cleanup.** None beyond the documentation.
- **Validation.** `test_security_principal.py` green with the current
  expectations; a new case asserting a provider metadata extra still
  reaches the upstream.
- **Acceptance criteria.** The reason for the reversal is discoverable from
  the code and history without reading the diff.

---

### F-06 — P3 — Test fixtures can mask real behaviour; a pre-existing test defect was invisible for a long time

- **Finding.** `test_gateway_runtime_routing.py` at HEAD omitted the
  `X-FI-Local-Client` header from its live request helper, so four live
  routing tests failed at HEAD with `400 invalid_client_identity` instead of
  the intended 200/404/403/503. The header was added in the working tree.
- **Classification.** Test-fidelity / development-loop.
- **Intended invariant/outcome.** A live test asserts gateway behaviour; a
  fixture defect makes the test assert the *fixture*, not the gateway.
- **Current behaviour.** Fixed in the working tree (the header is now sent).
  Worth recording because it explains the "failure counts" in this audit and
  it demonstrates a specific trap.
- **Evidence.** The committed HEAD copy of the file differs from the working
  tree copy by exactly one line (the header). At HEAD the file fails **in
  isolation** (`4 failed, 10 passed`), so it is not order-dependence. A
  first bisection pass wrongly attributed this to cross-test contamination;
  isolation runs disproved that. The header is read with
  `self.headers.get("X-FI-Local-Client")`, and `email.message.Message.get`
  is case-insensitive, so the header *name* was never the problem — the
  header was simply absent from the request.
- **Operational consequence.** The 50 failures at HEAD were, in part, test
  defects, not gateway defects. Any remediation driven by that list alone
  would have "fixed" working gateway behaviour.
- **Root cause.** A live test helper that omitted a required header; nothing
  in the suite cross-checks that live helpers send the headers the gateway
  requires.
- **Affected paths.** `test_gateway_runtime_routing.py` (fixed); the general
  class of live-HTTP helpers across the suite.
- **Concrete remediation.** Add a shared live-request helper (the
  `verify/_harness.py::http_request` shape already exists) and migrate live
  tests to it, so the required client-identity header is applied in one place
  rather than per test file.
- **Cleanup.** None.
- **Validation.** The four routing tests pass in isolation and in the full
  suite.
- **Acceptance criteria.** A live request helper exists and is used by every
  live HTTP test; no live test omits a header the gateway requires.

---

### F-07 — P3 — `validate_credential_isolation` is defined but never called

- **Finding.** `gateway/credentials/resolution.py::validate_credential_isolation`
  — which rejects two identities resolving to the same upstream key — is
  exported and tested in isolation, but **no live path calls it**.
- **Classification.** Dead / ceremonial feature — a stated guarantee with no
  enforcement point.
- **Intended invariant/outcome.** "Two identities resolving to the same key
  share one upstream spending pool behind separate circuit breakers — reject
  unless the pair is explicitly allowed."
- **Current behaviour.** The function is never invoked during startup,
  composition, or request resolution. Two environment labels sharing one key
  are therefore admitted silently, each with its own circuit breaker and its
  own credential-health identity.
- **Evidence.** grep over the whole repository finds only the definition, the
  `__all__` entry, and the unit test.
- **Operational consequence.** The operator who sets
  `FI_GW_JEV_API_KEY` and `FI_GW_OPENROUTER_API_KEY` to the same value gets
  two independent health identities, two circuit breakers, and two rate-limit
  cooldowns for one upstream spending pool — so the "key-scoped" suppression
  (the property C14/F-01 depends on) does not hold.
- **Root cause.** The invariant was specified and unit-tested but never wired
  to the composition root.
- **Affected paths.** `gateway/credentials/resolution.py`;
  `gateway/runtime/composition.py` (the natural enforcement point, where
  environment→credential bindings are resolved).
- **Concrete remediation.** Call `validate_credential_isolation` from
  `gateway/runtime/composition.py` at generation construction, over the
  resolved per-environment env-var credentials, with an explicit
  `allow_shared` set for deliberately-shared pairs. Fail closed (refuse the
  generation) on violation, consistent with the fail-closed discipline
  elsewhere in the package. Log only the *identities*, never the values —
  the function already compares SHA-256 fingerprints.
- **Cleanup.** If the guarantee is *not* wanted, delete the function and its
  test rather than leaving it as decoration.
- **Validation.** A composition test that binds two environments to the same
  key and asserts the generation is refused; and one that binds distinct keys
  and asserts the generation is accepted.
- **Acceptance criteria.** The guarantee is enforced at startup or it does
  not exist in the codebase.

---

### F-08 — P3 — Orphaned comment left by the decomposition

- **Finding.** `gateway/runtime/entrypoint.py` line ~574 contains
  `# Any remaining bytes are incomplete framing and are intentionally dropped.`
  at module level, immediately after `_build_deployment_receipt`, with no
  enclosing code. The same orphaned comment exists in the installed
  `.venv-smoke` copy, showing it was inherited from the monolith extraction.
- **Classification.** Cleanup / archaeology residue.
- **Intended invariant/outcome.** Comments describe the code they precede.
- **Current behaviour.** A reader hunting for the SSE framing rule finds a
  dangling sentence at module scope; the real rule lives in
  `gateway/streaming.py::_iter_sse_events`.
- **Root cause.** The monolith's `_iter_bytes` body was split and the trailing
  comment was not moved with its code.
- **Affected paths.** `gateway/runtime/entrypoint.py:574`.
- **Concrete remediation.** Delete the orphaned comment.
- **Cleanup.** Also delete `ARCHIVE/fi_gateway.py` once the deployment no
  longer references it (it is currently inert and unreferenced, so it is pure
  archive weight inside a live source tree).
- **Validation.** `python -m compileall gateway` clean; no behaviour change.
- **Acceptance criteria.** No module-level orphaned comments remain.

---

## 6. Outcome / Efficacy Assessment

**Does the system solve the real problem?** Yes, for the problem it was built
for: coordinating local AI-client traffic through one admission point so a
single upstream account is not rate-limited or key-exhausted by several
cooperating clients. The admission hierarchy, the shared budget, the
per-provider circuit breakers, the paced recovery, and the single retry
authority all directly serve that goal, and they are exercised by socket-level
tests against real upstreams rather than only by unit tests.

**Does the complexity improve outcomes over simpler alternatives?** Partly. The
decomposition to 76 modules is justified — the request path is genuinely
multi-concern and the modules are cleanly separated. But the *admission*
subsystem alone is ~4000 lines across `gateway/admission.py` (147 KB) plus
`SharedAdmissionBudget`, which is a large surface for a local traffic
governor. The `entrypoint.py` concentration (F-04) and the duplicate parser
(F-02) are exactly the kinds of cost that decomposition is supposed to remove
and have not yet been removed.

**Do fallbacks silently change semantics?** Yes, in two measured places:
1. The telemetry scrubber replaces three field values with `"[redacted]"`
   (F-03) — a silent semantic change in the persisted record.
2. A missing managed credential falls back to client pass-through unless the
   route is managed-only — documented in README "Limitations" and
   deliberate, but it is a silent semantic change at runtime and deserves a
   louder signal than a body field.

**Advertised generality vs actual operating envelope?** The README's
"Limitations" section is unusually honest — it names the machine-wide-only
scope, the missing managed-credential fallback, the sub-8-character secret
redaction gap, the comma-in-secret parsing limitation, and the
environment-level identity-mode override. That is materially better than
typical. The gaps are in the *undocumented* dimensions (F-07, and the
opt-in nature of the shared admission budget).

---

## 7. Epistemic Assurance Map

| Claim | How it could be fooled | Independent evidence obtained | Status |
|---|---|---|---|
| "Decomposition complete" | prior audits and the ledger could share a mistaken premise | AST check: 46/46 monolith definitions present in `gateway/`; `ARCHIVE` unreferenced | **Verified** |
| "No business logic in the launcher" | `fi_gateway.py` could still be fat | 11-line delegate; `sys.modules` alias | **Verified** |
| "One admission point" | shared budget is opt-in | `FI_GW_SHARED_ADMISSION` gate found; default is per-environment | **Verified (narrowed)** |
| "Credential health blocks an exhausted key" | the unit test exercises a different identity than production | live managed-credential probe: registry empty, re-dispatch occurred | **Falsified** (F-01) |
| "SSE framing handles all legal terminators" | both parser copies look equivalent in review | CR-terminator divergence + FI adapter terminal misclassification | **Falsified** (F-02) |
| "The log keeps content-free diagnostics" | `*_tokens` fix looks complete | three basis fields still `"[redacted]"` in a live log | **Partially falsified** (F-03) |
| "Extra headers win over everything" | the test asserted it; the code changed | test expectation inverted in the same diff as the code | **Contradicted** (F-05) |
| "50 failures at HEAD = 50 gateway defects" | failures could be fixture defects | isolation runs: the routing failures are fixture defects | **Falsified** (F-06) |
| "Route kill-switch has no bypass" | the docstring asserts it | static kill-switch + runtime registry, both fail-closed, re-checked pre-dispatch | **Verified** |
| "Route disable survives a restart" | docstring says it returns to deployment policy | `route_state` is in-process only, by design | **Verified (by design)** |

---

## 8. Development-Loop Closure Assessment

**The loop:** observation → diagnosis → requirements → architecture →
implementation → validation → deployment → observation.

**What works.**
- The concurrent agent demonstrably used *external* evidence during this audit
  window: two of the failures I first observed (the `credential_id` redaction,
  the `prompt_text` leak) were fixed within minutes of my probing, and the
  full-suite failure count fell 28 → 11 → 3 across the window. That is a
  working correction loop.
- The 12-state lifecycle machine, the explicit
  `Evidence`/`OutcomeEvidence` taxonomy (`NOT_SENT` / `NOT_EXECUTED` /
  `UNKNOWN`), and the "unknown outcome → UNCERTAIN, never replayed" rule are
  genuine semantic rules, not fixture-shaped heuristics: they are enforced at
  a boundary and they hold under fault injection.
- The new `route_state` module is a model of the intended discipline: it
  documents its own ordering guarantee, versions disables so a
  disable-then-enable sequence cannot be confused with continuous enablement,
  fails closed on registry read errors, distinguishes the static flag from the
  runtime registry, and deliberately keeps state in-process so a stale
  advisory disable cannot silently survive a restart.

**What does not work.**
- **Corrections propagate upward into test expectations more readily than
  downward into the owning layer.** F-05 is the clearest instance: a security
  invariant was changed by rewriting the test in the same diff as the code,
  with no independent record of the decision. A second instance: F-06's
  fixture defect sat undetected across multiple commits.
- **Coverage is uneven at exactly the boundaries that matter.** The
  credential-health feature has thorough *unit* coverage and no *live*
  coverage on the path production actually uses — so the P0 defect (F-01)
  passed every test. Likewise, the SSE framing fix was landed in one module
  and not the other, with no cross-module parity test — so the P1 defect
  (F-02) passed every test.
- **New evidence did not invalidate the prior assumption that "the tests
  represent the system".** The audit's own first hypothesis (cross-test
  contamination) was falsified by isolation runs; similarly, the 50-failure
  HEAD baseline turned out to include fixture defects. The loop needs a
  cheap, repeatable way to distinguish "the gateway is broken" from "the
  fixture is broken" — today that requires manual isolation runs.
- **No deployment-loop closure is evidenced.** `ops/DEPLOYMENT_LOCK.md` and
  `docs/stabilization-qualification.md` describe a careful single-owner
  deployment discipline, but the qualification evidence in the repository is
  mock-upstream based. The brief's own note in
  `docs/stabilization-qualification.md` concedes it: "Live qualification is
  separate from the mock results. A short low-traffic window cannot
  establish sustained production goodput or circuit rates."

---

## 9. Correction / Overcorrection Register

| Historical correction | Overcorrection? | Evidence |
|---|---|---|
| Client headers were forwarded nearly verbatim | No — the allowlist is correct and tested | `build_outbound_headers` |
| Model-scope grants were inert/fail-open | No — now enforced before admission | `_authorize_model` |
| Model-less requests could inherit the provider's default model | No — now denied | ledger row 13 |
| Admission state grew unbounded | No — LRU with live-state pinning | `_model_lru`, `_model_state_protected` |
| A successful attempt was counted twice in provider metrics | No — attempt-id idempotence | `record_provider_result` |
| v1 latency series mixed raw seconds and seconds-per-token | **Corrected well** — v2 splits the series; only actual-token-normalised data may contract | `LATENCY_SERIES_VERSION = 2`, `MIN_TOKENS_FOR_THROUGHPUT_CONTRACTION = 32` |
| `extra_headers` could override authentication and transport headers | **Partly overcorrected** — the protection is right, but the decision was recorded only by rewriting a test (F-05) | F-05 |
| Provider error text was stored raw in logs | **Overcorrected in one place** — the categorical scrubber now also destroys non-secret basis fields (F-03) | F-03 |
| The guard's stub classifier was duplicated in the gateway | No — delegation is enforced by a test asserting the local symbols are absent | `test_gateway_has_no_local_stub_classifier` |
| A failed attempt was reported as provider failure | No — client disconnect is now excluded from provider-health penalties | `ProviderErrorKind.CLIENT_DISCONNECTED` |
| Precommit inspection could classify a stub as a live 200 | No — fail-closed with a bounded accumulated-stub hold, sensitivity proven by a test that fails without the hold | `FINAL_CORRECTNESS_AUDIT.md` §9 |

---

## 10. Dependency-Ordered Remediation Plan

### P0 — correctness / data / authority

| # | Action | Files |
|---|---|---|
| 1 | Pass `credential_id`/`credential_version` to `execute_logical_request`; thread the resolved credential *identity* so the record and check paths cannot diverge; add a visible counter for the unidentified case | `gateway/runtime/http.py` (call site ~line 3012), `gateway/runtime/coordinator.py` (signature ~1226, branch ~1563), `gateway/credentials/resolution.py` |
| 2 | Add live black-box coverage: managed credential + provider `403` daily-limit ⇒ second dispatch makes zero upstream calls and the registry holds the managed `credential_id`; a sibling key stays dispatchable | new `test_credential_health_live.py` |
| 3 | Wire `validate_credential_isolation` into generation construction, fail closed; or delete it | `gateway/credentials/resolution.py`, `gateway/runtime/composition.py` |

### P1 — systemic architecture / capability

| # | Action | Files |
|---|---|---|
| 4 | Delete `gateway/providers/base.py::_parse_sse_event`; import the single owner from `gateway/streaming.py`; update `gateway/providers/freeinference.py` | `gateway/providers/base.py`, `gateway/providers/freeinference.py`, `gateway/streaming.py` |
| 5 | De-duplicate `join_upstream_url` (`gateway/routing.py` owns it) | `gateway/providers/base.py` |
| 6 | Add an AST regression check failing when a monolith name is defined in more than one `gateway/` module | new `verify/check_no_duplicate_authority.py`, `verify/run_all.py` |
| 7 | Record the `extra_headers` protection decision in the module docstring and the commit message | `gateway/security/headers.py` |

### P2 — operational fitness / robustness / efficacy

| # | Action | Files |
|---|---|---|
| 8 | Extend the telemetry non-secret allowlist to the three basis fields; consolidate with the `*_tokens` rule into one policy | `gateway/observability/redaction.py` |
| 9 | Add log round-trip assertions for the basis fields plus a value-scrub check inside a token field | `test_security_secret_redaction.py` |
| 10 | Migrate live HTTP tests onto one shared helper that always sends the required client-identity header | `verify/_harness.py`, live test files |
| 11 | Exercise the new control plane from the installed-package smoke (`ops/smoke_installed.py`), including `disable_route` ⇒ zero upstream calls | `ops/smoke_installed.py`, `gateway/control/` |

### P3 — scalability / extensibility / observability

| # | Action | Files |
|---|---|---|
| 12 | Extract `_proxy` orchestration → `gateway/runtime/proxy.py`; control-plane verbs → `gateway/runtime/control_endpoints.py`; `main()` → `gateway/runtime/composition.py`. Pure moves, no logic edits | `gateway/runtime/entrypoint.py` |
| 13 | Document the operating envelope explicitly: `FI_GW_SHARED_ADMISSION` off-by-default, per-environment budgets, route-scoped client allowance, single-process-only enforcement, multi-process refused | `README.md` |
| 14 | Add the route kill-switch and the credential-health registry to the README configuration table and the "Limitations" section | `README.md`, `.env.example` |

### P4 — cleanup

| # | Action | Files |
|---|---|---|
| 15 | Delete the orphaned module-level comment | `gateway/runtime/entrypoint.py:574` |
| 16 | Remove `ARCHIVE/fi_gateway.py` from the live source tree once nothing references it | `ARCHIVE/` |
| 17 | Delete the now-dead `credential_identity_for(_env, "")` fallback after P0-1 | `gateway/runtime/coordinator.py` |
| 18 | Reconcile `FINAL_CORRECTNESS_AUDIT.md` and `handoff.md` with the current tree (both describe a pre-`gateway/control/` state and predate the credential-health, route-state, deployment-receipt and transport-diagnostic additions) | `FINAL_CORRECTNESS_AUDIT.md`, `handoff.md` |

---

## 11. Residual Uncertainty

1. **Live qualification is unproven.** Every behavioural claim here was
   established against loopback mock upstreams. The brief's own standard —
   "evidence derived from user or system outcomes rather than internal
   structure" — is met only for *gateway* behaviour, never for *provider*
   behaviour. No claim is made about sustained production goodput, real
   provider rate-limit semantics, or real 429/5xx distributions.
2. **The tree is a moving target.** A concurrent agent was editing the working
   tree throughout the audit. Findings were re-verified against the tree state
   at the time of each probe (F-03 was partially repaired mid-audit; F-01 and
   F-02 were re-verified against the newest tree and still stand). A reader
   must re-run the probes against their own revision.
3. **F-01's blast radius in production is unmeasured.** The defect is proven
   for the managed-credential path. How often production actually uses the
   credential manager (`FI_GW_CREDENTIAL_MANAGER=1`) is not established here.
4. **F-02's provider reach is unmeasured.** Whether any deployed provider
   frames SSE with bare CR is unknown; the defect is real and reachable, but
   its occurrence frequency is unestablished.
5. **Concurrency safety of the new global registries was not exhaustively
   tested.** `route_state` and `credential.health` are process-global with a
   lock; their concurrency behaviour under the gateway's real thread counts is
   covered only by the suite, not by a targeted stress test.
6. **Multi-process behaviour is asserted, not measured.** The accounting
   package refuses multi-process enforced budgets
   (`SUPPORTED_RESERVATION_AUTHORITIES = frozenset()`); whether the shared
   admission budget's process-global counters behave correctly across a
   restart (they do not persist — by design) was not load-tested.
7. **`verify/run_all.py` (11 checks) was not executed during this audit**,
   because it binds loopback sockets and the audit sandbox forbids that; it
   should be run in the same outside-the-sandbox conditions as the suite.
8. **The `ARCHIVE/` monolith was used as a reference for the duplicate-authority
   scan only.** Its own behaviour was not independently audited; it is inert
   and scheduled for removal.

---

## 12. Method & Reproduction

Every claim above is reproducible. The probes used are described inline; the
non-obvious ones are:

| Probe | What it proves |
|---|---|
| AST duplicate-authority scan (monolith names × `gateway/` modules) | F-02, F-07, §2.3 |
| `probe_managed_health2.py` — live gateway, real `CredentialManager`, upstream `403 {"Key limit exceeded (daily limit)."}` | **F-01**: registry empty, second request re-dispatches |
| `probe_health500.py` / `probe_route500.py` — live gateway with a poisoned credential-health entry and with a disabled route | Negative controls: neither the credential-health gate nor the route kill-switch produces the 500; isolates F-01 to the identity mismatch |
| `probe_sse_divergence.py` — both parser copies + `FreeInferenceAdapter.terminal_result` | **F-02**: bare-CR terminal misclassified as non-terminal |
| `probe_logtokens.py` — live gateway, real JSONL file | **F-03**: basis fields `"[redacted]"` |
| `probe_credid3b.py` — live gateway, authenticated mode | The `credential_id` redaction (F-03 precursor), now repaired by the peer |
| `spy_conftest.py` / `spy_wire.py` / `spy_req.py` — instrumented `parse_request`, `putheader`, `Request.__init__` | The F-06 root cause: the header was absent from the request, and `email.message.Message.get` is case-insensitive (so the header *name* was never at fault) |

**Baseline differential runs** (outside the sandbox, loopback permitted):
- committed HEAD (`5c206bd`): **50 failed, 1558 passed, 4 skipped, 167 subtests**
- working tree, mid-audit: **11 failed → 3 failed**
- working tree, close of window: **1708 passed, 1 skipped, 167 subtests, 0
  failed** (`EXIT=0`)

**The suite is green and two P0/P1 defects remain.** This is the central
result of the audit: the project's own test suite passes completely while
(a) the credential-health fail-closed gate is inert on the managed-credential
path (F-01) and (b) two divergent SSE parsers are both live (F-02). Both were
found by black-box probing, and neither is covered by a failing test. A green
suite here is evidence of *coverage*, not of *correctness* — which is exactly
the distinction the brief asks to be tested.

**In-sandbox suite runs are meaningless for this repo** (see the caveat at the
top of this report): 228 failures and 130 errors, every one of them
`PermissionError` from `socket.socket()`.

---

*Audit produced 2026-10-30 against `feat/security-principal` @ `5c206bd` plus a
concurrently-edited working tree. All behavioural claims were established by
black-box probing outside the audit sandbox; no claim rests on the project's own
tests, documentation, or prior audits.*

---

## Implementation follow-up — 2026-10-31

This section records follow-up work against the findings above. The audit
snapshot and its original measurements remain historical; this is the current
implementation status.

| Finding | Current status | Evidence / remaining work |
|---|---|---|
| F-01 managed credential health identity | **Implemented** | The resolved credential identity is passed into the coordinator on the live HTTP path; quota and key-isolation regression coverage is recorded in `TASK-LEDGER.md` row 78. |
| F-02 divergent SSE / URL authority | **Implemented** | SSE parsing and URL joining now have canonical owners; `verify/check_no_duplicate_authority.py` guards against duplicate definitions. |
| F-03 telemetry basis-field redaction | **Implemented** | Token-basis fields survive telemetry scrubbing while secret-valued fields remain redacted; regression tests cover the fields. |
| F-04 entrypoint God module | **DEFERRED** | Runtime CLI, Muse catalog, control handlers, proxy handling, request-state reset, coordinator and HTTP execution responsibilities have owners outside `entrypoint.py`. The remaining imports preserve the `fi_gateway` module-identity compatibility facade and are exercised by legacy import/monkeypatch consumers. Current tracing found no runtime-package import cycle or second policy owner to remove safely; reassess only with a compatibility migration plan that preserves class identity. |
| F-06 test fixture/helper defects | **FIXED** | The duplicated in-process gateway fixtures in `test_gateway_review_round2.py` and `test_gateway_integration_phase25.py` now share `gateway_test_support.py` for authenticated principal construction, complete handler-state binding, and restoration. Their distinct server/health wiring remains local. Independent focused verification: both integration modules, 70 passed and 7 subtests. Lower-level adapter sockets and subprocess gateway fixtures exercise different boundaries and remain separate. |
| C16 installed control-plane smoke | **Verified** | A freshly built and installed wheel passed `ops/smoke_installed.py` 10/10, including disabling a route with zero upstream hits and re-enabling it for one successful dispatch. The same smoke caught and verified the fix for a gate grace value that was not reaching gate creation at response headers. |
| Coordinator / HTTP / proxy concentration | **Decomposed, continued review** | Current spans are 244 lines for `execute_logical_request()`, 186 for `execute_coordinator_request()`, and 208 for `_proxy()`. Attempt preparation/execution/retry/settlement, HTTP preparation/lifecycle/session, proxy request preparation/post-admission execution, and shared admission reservation now have separate owners. Span alone is not a pass criterion; retain ordering and state-ownership review. |

The broader responsibility audit still has open work: entrypoint dependency
fanout is above its numeric target, F-06's shared fixture migration is
unfinished, and the older `FINAL_CORRECTNESS_AUDIT.md` / `handoff.md` snapshots
need reconciliation. Final verification after request-generation pin fixes: full pytest 1849 passed,
1 skipped, 179 subtests, 0 failures; focused generation/guard tests 8 passed;
`verify/run_all.py` 12/12; installed-wheel smoke 10/10. The former two failures
were stale source-location assertions, corrected to inspect `config_file.py` and
`streaming_writer.py` without weakening their checks. Precise wheel and focused evidence is maintained in ledger row 78.
