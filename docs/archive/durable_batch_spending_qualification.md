# Durable Batch Spending & Capacity Enforcement Qualification Report

> **Historical qualification record.** `HEAD` and “Working Tree: Clean” below
> refer to the checkout used when this report was written, not the current
> repository state. The report does not pin that tested commit, so it is not
> evidence for the current candidate and does not authorize a live canary.
> Re-run qualification against an explicit commit before using it for release.

**Target Commit:** `HEAD` (descendant of `53d83d8`)<br>
**Repository:** `/home/bamn/Locus`<br>
**Status:** `development-qualified` · Ready for Authorized Single-Provider Production Canary<br>
**Working Tree:** Clean<br>

---

## 1. Executive Summary

This qualification document records the implementation, independent test evidence, failure containment semantics, and canary operating procedures for **Locus Increment 1 (Provider Capacity Ownership)** and **Increment 2 (Durable Batch Spending Enforcement & Hardening)**.

All known defects, including durability persistence verification on missing rows, zero-token provenance requirements, publication-failure latching, and operator batch submission gate bypasses, are resolved and verified.

---

## 2. Core Architectural Remediations & Invariants

### A. Provider Capacity Ownership & Publication Safety
1. **Sole Authoritative Writer:**
   - [`BatchSubmissionService.set_provider_capacity(provider, limit)`](file:///home/bamn/Locus/gateway/batch/service.py#L190-L205) is the single entry point for installing provider capacity ceilings.
   - Calling workers via `acquire()` can no longer mutate the shared ceiling.
2. **Fail-Closed Publication Latching:**
   - In [`gateway/runtime/publication.py`](file:///home/bamn/Locus/gateway/runtime/publication.py#L51-L68), failures during capacity ceiling installation latch `"batch_provider_capacity_publication"` into `runtime._publication_failure` and raise [`RuntimePublicationError`](file:///home/bamn/Locus/gateway/runtime/composition.py#L43-L54).
   - Reload endpoints surface HTTP 503 `runtime_publication_incomplete`.
3. **Shared Upstream-Producing Gate ([`gateway/runtime/handler_batch.py`](file:///home/bamn/Locus/gateway/runtime/handler_batch.py#L234-L245)):**
   - Both client (`POST /v1/batches`) and operator (`POST /__locus_gateway_batches/submit`) batch endpoints check `self._assert_upstream_dispatch_ready()` before reading submission bodies, inserting jobs, or initiating execution.
   - Any active publication failure returns HTTP 503 `runtime_publication_incomplete`, creating zero jobs and initiating zero upstream dispatches.
4. **Preservation of Safe Non-Dispatching Endpoints:**
   - Diagnostic endpoints (`/__locus_gateway_status`, `/__locus_gateway_health`, `/__locus_gateway_metrics`, `/api/live`), administrative inspection (`/__locus_gateway_batches`), client inspection (`GET /v1/batches/{id}`), client cancellation (`POST /v1/batches/{id}/cancel`), operator cancellation, and reload (`/__locus_gateway_reload`) remain functional while runtime is degraded (`allow_degraded=True`).

### B. Durable Monetary Budget Enforcement
1. **Fail-Closed Durability Verification:**
   - In [`gateway/batch/budget.py`](file:///home/bamn/Locus/gateway/batch/budget.py#L258-L305), `_retain()`, `settle()`, and `release_unspent()` inspect `updated = store.update_budget_reservation(...)`.
   - If `update_budget_reservation()` returns `False` (row missing) or throws an exception, the in-memory hold is preserved, [`BudgetGuard`](file:///home/bamn/Locus/gateway/accounting/budgets.py) and [`AccountingService`](file:///home/bamn/Locus/gateway/accounting/service.py) are marked degraded, further billable admissions are refused via `AccountingDegradedError`, and a `RuntimeError` is raised.
2. **Provenance-Verified Zero-Token Settlement:**
   - In mixed batch outcomes, 0 input/output token counts are only accepted as proof of zero billing when backed by authoritative `KNOWN` or `REPORTED` provenance (`in_prov`, `out_prov`), or an authoritative unbilled verdict (`confirmed_not_executed` / `unbilled`).
   - Unproven or estimated zeros retain conservative liability: $L = \max(0, \text{estimate} - \text{priced\_spend})$.
3. **Multi-Restart Exposure Recovery:**
   - On startup, [`BatchJobStore.reconcile_interrupted()`](file:///home/bamn/Locus/gateway/batch/store.py#L930-L1170) restores retained and retained_partial reservations into `BudgetGuard.retain_liability()` even across repeated restarts.
4. **Output Ceiling Validation:**
   - Truncation of float ceilings like `max_tokens=1.9` is rejected; an explicit positive integer is required.

---

## 3. Independent Verification & Test Execution Evidence

All test suites execute without live external provider network calls (using loopback HTTP stubs or mocked transport).

### 1. HTTP Entry-Point Publication Failure Gate
```bash
python3 -m pytest -p no:sugar -k "test_publication_failure_blocks_client_and_operator_batch_submission_http" test_batch_execution_http.py
```
**Result:** 1 passed in 1.73s.
- `POST /v1/batches` returns HTTP 503 (`runtime_publication_incomplete`).
- `POST /__locus_gateway_batches/submit` returns HTTP 503 (`runtime_publication_incomplete`).
- Invariant verified: 0 jobs created in store, 0 upstream provider hits.
- Invariant verified: Client inspection/cancellation and operator inspection/cancellation succeed.

### 2. Full HTTP Batch Execution Suite
```bash
python3 -m pytest -p no:sugar test_batch_execution_http.py
```
**Result:** 12 passed in 16.16s.

### 3. Durable Spending Enforcement Suite
```bash
python3 -m pytest -p no:sugar test_batch_durable_spending_enforcement.py
```
**Result:** 17 passed in 2.30s (including P0 missing durable row fault injection and P1 estimated zero token tests).

### 4. Provider Profiles & Capacity Authority Suite
```bash
python3 -m pytest -p no:sugar test_batch_provider_profiles_and_scheduling.py
```
**Result:** 22 passed in 3.19s (including `test_provider_capacity_publication_failure_fails_closed`).

### 5. Legacy Batch Settlement & Mocked Transports
```bash
python3 -m pytest -p no:sugar test_batch_durable_budget_settlement.py test_batch_native_executors.py
```
**Result:** 24 passed in 2.44s (including OpenRouter, OpenAI, and Anthropic mocked transport lifecycles).

### 6. Full Batch Test Suite
```bash
python3 -m pytest -p no:sugar test_batch*.py
```
**Result:** 211 passed in 80.44s.

### 7. Full Accounting Test Suite
```bash
python3 -m pytest -p no:sugar test_accounting*.py test_gateway_accounting.py test_gateway_runtime_accounting.py
```
**Result:** 137 passed in 6.88s.

### 8. Chrome CDP Browser Smoke Suite
```bash
python3 ops/smoke_dashboard_browser.py
```
**Result:** `PASS` (desktop and mobile headless Chrome CDP smoke; multi-key creation, rotation, and revocation verified).

### 9. Fast Qualification Suite
```bash
python3 ops/qualify.py --profile fast
```
**Result:** `development-qualified` (0 missing gates, 171 passed, all security invariants passed).

---

## 4. Deployment Configuration & Canary Protocol

### Mandatory Budget Prerequisites (`gateway/config_validation.py:231–263`)
Setting a positive daily batch budget (`LOCUS_BATCH_BUDGET_USD > 0`) requires fail-closed accounting and single-process coordination. The configuration validator rejects positive budgets unless the following prerequisites are met:
1. `LOCUS_BUDGET_MODE=enforce`: Batch budget enforcement is not operational in observe mode; it must be set to `enforce`.
2. `LOCUS_ACCOUNTING_MODE=durable` (or `sqlite`): In-memory accounting cannot persist reservations across restarts or reloads.
3. `LOCUS_LEDGER_PATH=/var/lib/locus/ledger.sqlite3`: Path to durable SQLite storage for `SpendLedger`.
4. `LOCUS_PRICES_PATH=/etc/locus/prices.json`: Path to a validated, existing JSON model price table (`os.path.isfile(prices_path)` is enforced).
5. `LOCUS_PROCESS_COUNT=1`: Multi-process configurations cannot share an in-memory accounting domain or budget guard across processes.

> [!NOTE]
> Usage provenance handling (requiring authoritative `KNOWN` / `REPORTED` token evidence or retaining conservative liability) is natively enforced in `gateway/batch/budget.py` and requires no configuration toggle (there is no `LOCUS_BATCH_REQUIRE_PROVEN_USAGE` flag).

### Authorized Canary Configuration

The **environment file** (e.g. `/etc/locus/gateway.env`, systemd `EnvironmentFile=`, or container environment) is the canonical, fully supported deployment mechanism for the native batch canary:

```bash
# Core Accounting & Enforcement Prerequisites (Environment)
LOCUS_BUDGET_MODE=enforce
LOCUS_ACCOUNTING_MODE=durable
LOCUS_LEDGER_PATH=/var/lib/locus/ledger.sqlite3
LOCUS_PRICES_PATH=/etc/locus/prices.json
LOCUS_PROCESS_COUNT=1

# Native Batch Canary Settings
LOCUS_BATCH_ENABLED=1
LOCUS_BATCH_NATIVE_PROVIDERS="openrouter"
LOCUS_BATCH_PROVIDER_PROFILES='{"openrouter": {"max_background_inflight": 2, "max_active_jobs": 4}}'
LOCUS_BATCH_BUDGET_USD=5.00
```

> [!IMPORTANT]
> **TOML Configuration Scope:**<br>
> `gateway/config_file.py` parses scalar `GatewayConfig` fields under `[gateway]` or `[policies]`. It currently does not support tuple-valued keys like `batch_native_providers`, nested provider profile tables, or environment-only accounting parameters (`LOCUS_BUDGET_MODE`, `LOCUS_ACCOUNTING_MODE`, `LOCUS_LEDGER_PATH`, `LOCUS_PRICES_PATH`, `LOCUS_PROCESS_COUNT`). All batch canary and accounting enforcement parameters must be supplied via the service environment.

---

## 5. Emergency Rollback & Containment Procedure

> [!CAUTION]
> **NEVER use `LOCUS_BATCH_BUDGET_USD=0` as a kill switch.**<br>
> In `gateway/config.py`, setting `LOCUS_BATCH_BUDGET_USD=0` explicitly means the batch budget is **unset/unlimited**, removing monetary constraints rather than stopping execution.

> [!WARNING]
> **Local Shell Exports Do Not Modify the Running Gateway.**<br>
> Running `export LOCUS_BATCH_ENABLED=0` in an operator's shell modifies only that shell's local environment. It has zero effect on an already-running gateway daemon process. You must apply containment through the gateway's authoritative reload mechanisms.

### Immediate Containment Vectors

#### Vector 1: Authenticated HTTP Payload Reload (Recommended & Fastest)
`gateway/runtime/http_control.py` requires configuration changes inside a `config` object. Top-level configuration keys outside `config` are ignored, and an empty parsed configuration falls back to an environment rebuild. Record the current generation, then send the explicit delta wrapped in `"config"`:

```bash
generation_before=$(curl -fsS \
  -H "X-Locus-Gateway-Status-Key: $STATUS_KEY" \
  http://127.0.0.1:8080/__locus_gateway_status | jq -e '.generation')

curl --fail-with-body -sS -X POST \
  -H "Content-Type: application/json" \
  -H "X-Locus-Gateway-Status-Key: $STATUS_KEY" \
  --data-binary '{
    "config": {
      "batch_enabled": false,
      "batch_native_providers": []
    }
  }' \
  http://127.0.0.1:8080/__locus_gateway_reload
```
This bypasses file-editing latency and atomically updates the active generation in memory.

> [!IMPORTANT]
> **Persist In-Memory Containment to Authoritative Service Environment:**<br>
> The HTTP payload reload applies immediate in-memory containment to the active generation. However, if the underlying service environment still enables native batches, a subsequent service restart or empty environment reload will restore those settings. Following immediate containment via Vector 1, operators **must** persist the disabled settings in the authoritative service configuration (e.g. `/etc/locus/gateway.env`), ensuring missing entries are appended rather than silently skipped:
> ```bash
> grep -q '^LOCUS_BATCH_ENABLED=' /etc/locus/gateway.env && \
>   sed -i 's/^LOCUS_BATCH_ENABLED=.*/LOCUS_BATCH_ENABLED=0/' /etc/locus/gateway.env || \
>   echo 'LOCUS_BATCH_ENABLED=0' >> /etc/locus/gateway.env
>
> grep -q '^LOCUS_BATCH_NATIVE_PROVIDERS=' /etc/locus/gateway.env && \
>   sed -i 's/^LOCUS_BATCH_NATIVE_PROVIDERS=.*/LOCUS_BATCH_NATIVE_PROVIDERS=""/' /etc/locus/gateway.env || \
>   echo 'LOCUS_BATCH_NATIVE_PROVIDERS=""' >> /etc/locus/gateway.env
> ```

#### Vector 2: Service-Managed Daemon Environment (systemd / supervisor / container)
If the gateway is managed as a system service reading an environment file:
1. Update the authoritative environment file (e.g. `/etc/locus/gateway.env` or unit drop-in):
   ```bash
   LOCUS_BATCH_ENABLED=0
   LOCUS_BATCH_NATIVE_PROVIDERS=""
   ```
2. Restart or reload the daemon service unit:
   ```bash
   sudo systemctl restart locus-gateway
   ```

#### Vector 3: TOML-Started Gateway SIGHUP Reload
If the gateway was launched with `--config /path/to/config.toml`:
1. Edit the configuration file to disable batch operations.
2. Send SIGHUP to the gateway PID:
   ```bash
   kill -HUP $GATEWAY_PID
   ```

> [!NOTE]
> An empty-body HTTP reload (`POST /__locus_gateway_reload` with no payload) invokes `env_rebuild_candidate()`, which rebuilds configuration from process environment variables, **not** from the TOML file. For a TOML-started service, use `kill -HUP $GATEWAY_PID` (which re-evaluates the recorded TOML startup source) or issue an explicit HTTP configuration payload reload as in Vector 1.

### Containment Rules & Invariants
1. **Retain the Spending Ceiling:**<br>
   Do **NOT** set `batch_budget_usd = 0` during rollback. Retaining `batch_budget_usd = 5.00` ensures that any lingering in-flight or reconciling batch operations remain capped by the local accounting guard.
2. **Mandatory Post-Containment Verification:**<br>
   **Never treat a shell command, SIGHUP signal, or HTTP 200 response as self-evident proof of containment.**<br>
   Verify generation advancement, effective policy states, and fail-closed submission rejection:
   ```bash
   # 1. Assert generation strictly advanced and batch_enabled is false
   generation_after=$(curl -fsS \
     -H "X-Locus-Gateway-Status-Key: $STATUS_KEY" \
     http://127.0.0.1:8080/__locus_gateway_status | \
     jq -e '.generation')

   test "$generation_after" -gt "$generation_before"

   curl -fsS \
     -H "X-Locus-Gateway-Status-Key: $STATUS_KEY" \
     http://127.0.0.1:8080/__locus_gateway_status | \
     jq -e '.settings.batch_enabled == false'

   # 2. Assert batches control endpoint reports batch disabled and empty native providers
   curl -fsS \
     -H "X-Locus-Gateway-Status-Key: $STATUS_KEY" \
     http://127.0.0.1:8080/__locus_gateway_batches | \
     jq -e '.enabled == false and .native_providers == []'

   # 3. Assert client submission strictly fails closed with HTTP 403 and error code batch_disabled
   response=$(mktemp)
   trap 'rm -f "$response"' EXIT

   code=$(curl -sS -o "$response" -w '%{http_code}' \
     -X POST \
     -H "Content-Type: application/json" \
     -H "Authorization: Bearer $CLIENT_KEY" \
     -d '{"requests":[]}' \
     http://127.0.0.1:8080/v1/batches)

   test "$code" = "403" && \
   jq -e '.error.code == "batch_disabled"' "$response"
   ```
3. **Upstream Remote Reconciliation & Provider Billing Decoupling:**<br>
   Local configuration changes (`batch_enabled = false` and retaining `$5.00` budget ceiling) protect Locus from admitting new work and bound local accounting exposure, but **cannot guarantee that previously accepted external jobs will cease execution or stop incurring charges on upstream provider systems** (e.g. OpenRouter / OpenAI / Anthropic batch queues).
   - Query running jobs via operator inspection: `GET /__locus_gateway_batches`.
   - Explicitly issue cancellation requests: `POST /__locus_gateway_batches/{job_id}/cancel`.
   - Inspect upstream provider dashboards / APIs directly to confirm terminal remote status.
   - Verify billing statements and cross-reference against `SpendLedger` before restoring batch admission.

---

## 6. Known Limitations

1. **Post-Install Publication Containment:**<br>
   Publication failures in `publish_runtime_to_handler` occur after `install_generation()` commits the generation reference. The runtime correctly latches `publication_failure` and blocks all new request planning, but does not roll back to the prior generation.
2. **Provider-Side Execution Decoupling:**<br>
   Once a native batch is accepted by an external upstream provider (e.g. OpenAI / Anthropic batch APIs), canceling it locally or disabling Locus does not guarantee the upstream provider has ceased execution or will not bill for completed requests. Reconciliation requires polling terminal status or explicit remote cancellation.
