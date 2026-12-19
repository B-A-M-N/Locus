# Batch inference contracts (gateway/batch)

Foundational, default-off contracts. The native allowlist
(`LOCUS_BATCH_NATIVE_PROVIDERS`) is empty by default, so this package
alone cannot activate native or live traffic.

Native dispatch IS wired. `native_executor_factory.py::build_native_executor`
constructs a native executor only when the provider DECLARES
`FEATURE_NATIVE_BATCH`, the operator allowlists that provider, and the
active generation carries a real `BatchExecutorAuthority`. Every other
combination fails closed and the submission answers 501
`batch_native_unsupported`.
`native_executor_factory.py::serving_capacity_mode` binds foreground headroom
to the generation's physical capacity authority and refuses a mismatch with
the current serving configuration; the HTTP handler does not choose this
authority.

## Owners (single authorities)

- `job.py` — record/result/usage model, money conversion, state enum.
- `schema.py` — batch SQLite table/index creation, schema-version metadata,
  and forward-only legacy migrations. `BatchJobStore` owns the database path,
  connection, permissions, lock, and transaction lifetime.
- `record_codec.py` — canonical JSON encoding/decoding, strict persisted enum
  validation, and SQLite job-row hydration, including historical optional
  column defaults. It performs no SQL or connection management.
- `job_projection.py` — content-free list/detail read models, terminal result
  counts, and the bounded 400-result detail window. The HTTP handler retains
  identity resolution, nondisclosure response mapping, pagination, and
  response framing; `BatchSubmissionService.get_authorized_job` composes the
  durable lookup with the existing `access_policy.py` decision.
- `runtime_policy.py` — the single `GatewayConfig`-to-batch-runtime policy
  projection, including strict numeric validation, defaults, and collection
  normalization. Submission staging policy remains separately owned by
  `policy.py`.
- `submission_attempt_state.py` — conditional `PENDING` to `SUBMITTING` claim
  and explicit retryable-submit count SQL on the caller's transaction. The
  store retains connection, lock, transaction, commit, and hydration ownership.
- `submission_limits.py` — one ordered, read-only early-rejection check for
  global/provider active jobs, request count, job size, and serialized payload
  size. Atomic capacity enforcement remains in the service/store submission.
- `submission_flow.py` — common post-validation client/operator submission
  flow: early limit feedback, immutable per-submission policy snapshot,
  durable service call, and typed failure mapping. HTTP routes retain caller
  authentication, identity/generation binding, executor eligibility, and
  response framing; the service/store retain atomic capacity and persistence.
- `recovery_policy.py` — pure restart classification from persisted state,
  execution mode, upstream-id presence, submission-attempt count, and staged
  payload presence. It returns only a summary bucket and optional target state;
  `store.py` retains job-state SQL transitions and payload cleanup.
- `recovery.py` — restart reconciliation orchestration over one store-owned
  transaction: lifecycle classification, job/payload updates, and liability
  restoration through the existing repositories. The store retains lock,
  connection, transaction, retry, and commit ownership.
- `budget_recovery.py` — idempotent reconstruction of retained liabilities,
  active holds, and inconsistent terminal reservations into the accounting
  authority. It uses the caller-owned connection and reservation repository;
  `store.py` retains locks and transaction ownership.
- `pending_cancellation.py` — local cancellation of jobs that provably have
  no upstream work. It rechecks job state and mode inside the transaction and
  coordinates the job, staged payload, result artifact, and reserved budget
  row. `BatchJobStore` supplies its canonical connection, lock, repositories,
  and owns the transaction; native queued jobs remain pollable and use the
  cancellation-request path.
- `cancellation_request.py` — conditional cancel-flag persistence for native
  `QUEUED` and `SUBMITTING`/`RUNNING`/`UNCERTAIN` jobs. It excludes terminal,
  pending, and gateway-managed queued rows; the store retains transaction and
  record retrieval ownership.
- `cancellation_dispatch.py` — composes durable intent with provider cancel
  methods for allowlisted native Anthropic/OpenAI jobs. It preserves the
  intent when current generation bindings or provider results prevent remote
  confirmation; OpenRouter remains poll-only.
- `terminal_retention.py` — coordinated pruning of expired staging/artifacts
  and old terminal jobs on the caller's transaction. The store retains the
  connection, lock, and transaction boundary; payload/artifact row SQL stays
  in repositories, while terminal job selection/deletion stays here.
- `BatchSubmissionService.prune_expired()` owns the retention sweep result:
  staging and terminal cleanup produce separate immutable counts and
  content-free failure codes. A staging cleanup failure does not suppress the
  terminal sweep; authenticated operator list/detail responses expose an
  incomplete cleanup result without exception text.
- `store.py` — durable lifecycle, idempotency, CAS claim, reconciliation,
  atomic job-plus-payload submission, and transaction-coupled retention. It
  owns connections, permissions, locking, and transaction boundaries; it reads
  ordered results before handing the row and result rows to the codec.
- `budget_reservations.py` — SQL and row mapping for durable budget
  reservations on a caller-owned SQLite connection; it never opens or commits
  transactions, including during job cancellation and recovery.
- `payload_access.py` — strict executor authority, the `SUBMITTING` read gate,
  owner-only access checks, expiry cleanup policy, and decoding on one
  transaction snapshot supplied by `BatchJobStore`. The store retains
  connection, write lock, and transaction ownership.
- `payload_staging.py` — staged payload input, byte-cap, TTL, owner, job-state,
  and request-manifest policy. It operates on the store's transaction and
  repository; `BatchJobStore` retains lock, connection, and commit/rollback.
- Durable budget restoration uses `BudgetGuard.restore_hold`, the accounting
  authority's idempotent API for rebuilding an already-authorized live hold.
  Batch replay and restart reconciliation pass persisted reservation identity
  and scope; they do not inspect or mutate the guard's private lock/list.
- `payload_repository.py` — staged-payload row SQL on caller-owned connections;
  payload access policy belongs to `payload_access.py`, while job payload
  staging policy belongs to `payload_staging.py`. `BatchJobStore` retains
  connection, lock, and transaction ownership.
- `result_artifacts.py` — owner-checked result artifact CRUD and expiry pruning
  over the same store connection factory and write lock, including a
  caller-transaction delete for compound cancellation; it owns no database.
- `results_repository.py` — serialized per-request result row SQL using
  caller-owned connections, including full result-set replacement on one
  caller-owned transaction; JSON serialization stays with the store and
  hydration belongs to `record_codec.py`.
- `job_queries.py` — read-only job selection, filtering, pagination, and count
  queries through the store's injected query and hydration callbacks. Its
  active-job capacity query borrows the store's already-open write transaction
  so capacity checks remain atomic with submission. The store retains
  connection, transaction, record codec, and public store ownership; this query
  owner has no mutable database state.
- `service.py` — authorization, mode resolution, gateway-managed execution
  through the existing inference leaf and admission controller.
- `managed_runner.py` owns job claims, per-result and usage persistence, and
  terminal transitions. `dispatch_window.py` owns only bounded concurrent
  fan-out, refill, and draining of launched items; it receives execution,
  cancellation, uncertainty, and result-recording callbacks from the runner.
- `submission.py` — bounded envelope validation and immutable submission
  construction using the request's pinned generation.
- `submission_envelope.py` — shared UTF-8 JSON decoding and top-level object
  requirement for client and operator submission routes. HTTP framing,
  authentication, status mapping, and domain validation remain with their
  existing owners.
- Operator route membership is validated against that same pinned serving
  generation. Handler environment mirrors are a compatibility fallback only
  when no serving application is attached.
- `submission_replay.py` — exact replay matching and conflicting idempotency
  key policy across both submission paths. `submission_race.py` — shared
  post-rollback exact replay recovery after an insert uniqueness conflict.
  `BatchJobStore` keeps transaction, connection, and durable job retrieval.
- `execution_context.py` — projects executable model, target, endpoint, and
  opaque credential capacity identity from that generation.
- `go_admission.py` — owns each managed batch item's Go reservation queue
  cancellation, permit ownership, and exactly-once settlement. It uses the
  shared Go lease supervisor from the request admission owner. The sidecar
  stays the capacity decision and state authority; Python admission remains
  the execution authority only in Python or shadow mode.
- `runtime/handler_batch.py` — HTTP surface and policy projection; it
  delegates validation and scope resolution to the batch owners and creates
  no second policy. Native executor eligibility and capacity-authority
  selection stay with `native_executor_factory.py`.
- `runtime/batch_runtime_owner.py` — runtime-owned provider-capacity registry,
  service/supervisor initialization, restart reconciliation, recovery-loop
  publication, reload, and bounded shutdown. `Runtime` owns this lifecycle
  object; the handler is a consumer. Direct class-based fixtures retain a
  compatibility owner and legacy capacity facade.

Admission, coordinator, and accounting keep their existing authorities;
batch reuses them, never duplicates them.

## Submission versus inference work

`POST /v1/batches` authenticates and durably registers a local job. The
registration endpoint is local and non-billable: creating the job does not
acquire a generation permit. Gateway-managed requests acquire admission for
each actual attempt. Durable budget settlement for managed attempts is not
established by the current runner. Native provider submission uses its
existing admission-authorized budget reservation. Listing, reading, and
cancelling jobs are local non-billable operations.

## Mode resolution: capability AND operator enablement

`BatchSubmissionService.resolve_execution_mode(requested, caps, provider=..., native_providers=...)`

| requested | declared | allowlisted | result |
|---|---|---|---|
| `gateway_managed` | any | any | `GATEWAY_MANAGED` |
| `provider_default` | yes | yes | `NATIVE` |
| `provider_default` | yes | no | `GATEWAY_MANAGED` |
| `provider_default` | no | any | `GATEWAY_MANAGED` |
| `native` | yes | yes | `NATIVE` |
| `native` | no | any | raise `BatchNotNativeCapable` |
| `native` | yes | no | raise `BatchNotNativeCapable` (fail-closed, never weakened) |
| any other spelling | any | any | raise `ValueError` (never falls through to a default) |

`gateway.providers.capabilities.native_batch_mode` remains the pure
capability check; it does not imply operator enablement.

Config: `LOCUS_BATCH_NATIVE_PROVIDERS` (comma list, default empty),
`LOCUS_BATCH_MAX_TOTAL_PAYLOAD_BYTES` (default 16777216),
`LOCUS_BATCH_STAGING_RETENTION_SECONDS` (default 86400),
`LOCUS_BATCH_FOREGROUND_HEADROOM_ENABLED` (default 0),
`LOCUS_BATCH_FOREGROUND_HEADROOM_RESERVE` (default 1).

## State machine

```
PENDING --claim_submission (CAS)--> SUBMITTING
SUBMITTING --remote id--> QUEUED --poll--> RUNNING --> COMPLETED/FAILED/CANCELLED
SUBMITTING, no remote id (interrupted) --> UNCERTAIN (never resubmit)
RUNNING (interrupted) --> UNCERTAIN
QUEUED native, remote id --> stays QUEUED (poll, never local-cancel)
QUEUED native, no remote id --> UNCERTAIN
PENDING + complete staged payload --> resumable (stays PENDING)
PENDING/QUEUED gateway-managed, no staged payload --> FAILED (local, not UNCERTAIN)
```

`claim_submission` is a conditional UPDATE (`WHERE state='pending'`):
exactly one worker wins across threads/processes sharing the SQLite file.

## Cancellation (split)

- Local `cancelled`: `PENDING` (any mode), `QUEUED` + `gateway_managed`.
- `cancellation_requested` only: `QUEUED` + `native`, `SUBMITTING`,
  `RUNNING`, `UNCERTAIN`. The flag never changes reported state.

## Money

`JobUsageSummary.cost_micros` is integer microdollars with provenance;
`cost_usd` is legacy whole-dollar compatibility only. Conversions use
`Decimal` (no float money math): `usd_to_micros` (HALF_EVEN),
`reserve_micros_from_usd` (CEILING — a reservation never under-reserves),
`micros_to_usd`. Migration preserves provenance exactly: historical
`UNKNOWN` stays `UNKNOWN` with no value and is never relabelled
`ESTIMATED`; only a KNOWN/ESTIMATED whole-dollar value converts
(`dollars * 1_000_000`). Fractional values are never truncated by
`_maybe_int`.

## Protected payload staging

Full request payloads are staged only in `batch_job_payloads` inside the
0600 store file — never in summaries, results, telemetry, or logs.
Submission is atomic: `submit_with_staged_payload` inserts the job row
(intent + request-manifest fingerprints in `requests_json`) and the
payload row in ONE SQLite transaction, so a staging failure rolls back
the job row too and surfaces a typed `BatchStagingError`. Exact
idempotent replays return the existing record without restaging;
conflicting replays (same client+key, different provider/account/mode/
manifest) raise `IdempotencyConflict`. Enforced at the owning layer:
total serialized cap (not only per-request), finite TTL (`<= 0` or
non-finite raises `ValueError`), job existence, owner match, state
exactly `PENDING`, and request-manifest fingerprint match on staging;
owner-only retrieval in `payload_access.py` REQUIRES a non-empty client (no
`client=None` bypass) and shares expiry deletion with the store transaction;
terminal-state deletion in the same transaction (a DELETE failure rolls back the transition, is retried
once, then raises `BatchPayloadCleanupError`; see
`cleanup_required_count()`), and prune-time cleanup. Internal executor
reads go through the distinct `get_staged_payload_for_executor`, which
fails closed unless the job is `SUBMITTING` and the caller carries trusted
executor authority from a pinned generation.

### Security posture (honest)

The 0600 file mode is NOT encryption and NOT secure erasure. Staged
payloads are plaintext inside the SQLite store: they may persist in
the WAL file, in backups/snapshots of the state directory, and in
freed database pages after deletion until the file is vacuumed or
overwritten. Anyone who can read the store file (or a backup of it)
can read staged request contents until they expire or are deleted.
Do not stage payloads you would not accept in plaintext at rest;
keep the state directory and its backups access-controlled, and set
`LOCUS_BATCH_STAGING_RETENTION_SECONDS` as low as your restart-resume
needs allow.

A deployment that stages sensitive prompts needs an EXPLICIT storage
policy: encryption at rest where the deployment requires it, private
backups of the state directory, bounded retention, and key management
that survives a restore. File mode alone does not satisfy that policy.

## OpenRouter native batch executor (default-off)

`openrouter_executor.py` implements the OpenRouter native batch
executor (`POST /api/v1/batches`, `GET /api/v1/batches/{id}`). It is
wired into HTTP dispatch behind the enablement gates: the executor is
constructed only when the OpenRouter adapter DECLARES
`FEATURE_NATIVE_BATCH`, the operator allowlists it, and the active
generation carries a real `BatchExecutorAuthority`; otherwise the
submission answers 501 `batch_native_unsupported`. Activation
additionally requires an explicitly constructed executor with a
RuntimeGeneration-derived `BatchExecutorAuthority`, a managed-credential
resolver, and (when a priced budget is configured) an existing-accounting-authority
reserver plus a priced estimate; foreground-headroom requirements fail closed
when no headroom guard is wired. Headroom reservation itself is an
opt-in guard injected by the operator, not implemented here.

- Enablement: `FEATURE_NATIVE_BATCH` (now declared by the OpenRouter
  adapter) AND `LOCUS_BATCH_NATIVE_PROVIDERS` allowlist AND principal
  provider/account scope. Any missing piece fails closed typed.
- Shape: one model + one endpoint (`chat`/`responses`/`messages`/
  `embeddings`); per-request model must match the pinned model.
  Streaming, session/conversation affinity, prompt-cache keys, and
  callback/webhook fields are rejected, never silently dropped.
- Privacy: OpenRouter batch retains data, so ZDR is incompatible with
  native batch; any ZDR requirement fails closed typed
  (`BatchPrivacyMismatch`).
- Submit: CAS claim PENDING->SUBMITTING before the provider call, then
  persist `upstream_batch_id` -> QUEUED on 202 acceptance. Transport
  failure or a malformed acceptance with no id -> UNCERTAIN (never
  resubmit); 429 is treated as proven pre-execution rejection (increments
  `submit_attempts`, job stays SUBMITTING and claimable within `max_submit_retries`);
  500..599 is treated as ambiguous acceptance (marks UNCERTAIN, settles partial
  budget liability, never resubmits to prevent duplicate upstream execution);
  other 4xx -> FAILED. Duplicate submit of a QUEUED job is idempotent (no second POST).
- Poll: provider `validating`/`finalizing`/`cancelling` stay QUEUED,
  `in_progress` -> RUNNING, terminal `completed`/`failed`/`expired`/
  `cancelled` map to COMPLETED/FAILED/FAILED/CANCELLED. Results must
  map exactly by `custom_id` (`req-<index>`) to all request indices;
  truncated, duplicate, or unmappable results -> UNCERTAIN, never
  partial-complete. Per-request failures inside a completed batch are
  recorded per-request with usage provenance (KNOWN only when the
  provider reported integer tokens). Poll 404 (ownership) -> UNCERTAIN
  typed; 429/5xx -> typed retryable, state unchanged.
- No-cancel: `request_cancel` sets `cancellation_requested` only; the
  job stays QUEUED/RUNNING until the provider is terminal and is never
  reported locally-cancelled.
- Results artifact: a bounded, content-free projection is saved to
  `batch_job_results_artifact` with an expiry; owner-only read
  (`client=None` raises), deleted on retention prune / expiry.
- Credentials: managed credential for the exact provider/account only;
  no client headers are forwarded; no cache-affinity assumptions.

### Foundation hardening (B)

- Store hydration fails closed: an unknown persisted mode/state raises
  `BatchRecordCorruptionError` (never defaults to GATEWAY_MANAGED/PENDING).
- Staging TTL/cap and security-relevant numeric batch config reject
  bool/str coercion (only real numeric types accepted).
- `cancel_pending` and `reconcile_interrupted` clean staged payloads
  with the same retry-once + `BatchPayloadCleanupError` contract as
  `update_state`.
- `service.get_staged_payload(client=None)` raises; internal executor
  reads require a `BatchExecutorAuthority` derived from a pinned
  `RuntimeGeneration`, not a caller-supplied executor string or allowlist.


## Increment 4 residuals (closed)

- **Authority isinstance**: executor authority is accepted only as a real
  `BatchExecutorAuthority` or a real `RuntimeGeneration`
  (`isinstance`-checked) carrying one on `batch_executor_authority` /
  `controllers["batch_executor"]`. Duck-typed lookalikes fail closed.
  `RuntimeGeneration.batch_executor_authority` is installed by
  generation build only when the native allowlist is non-empty
  (default None -> native off).
- **Recursive rejected keys**: streaming/session/cache-affinity/callback
  keys are rejected at ANY nesting level (`find_rejected_key`), never
  silently dropped.
- **Artifact failure surfaced**: a failed result-artifact save raises
  typed `BatchResultArtifactError` and reconciles the job to UNCERTAIN
  -- never silent COMPLETED-without-results.
- **429-on-submit retryable**: a provider-explicit 429/5xx increments
  durable `submit_attempts` and leaves the job SUBMITTING and claimable
  within the executor retry budget (`max_submit_retries`, default 3);
  exhausting the budget marks UNCERTAIN. A crash window (attempts == 0,
  no provider answer) still reconciles to UNCERTAIN, including on
  restart reconciliation.

## Anthropic + OpenAI native executors (default-off)

`anthropic_executor.py` (inline Message Batches: mixed request types,
`max_tokens>=1` required per request, executor-level provider cancel method,
partial results reconciled after cancel, 24h expiry -> FAILED) and
`openai_executor.py` (Files upload -> batch create -> poll ->
output/error file fetch, single pinned model, `completion_window="24h"`,
executor-level provider cancel method, completed-in-expired-batch charged) reuse the same
contract as the OpenRouter executor: CAS claim, `custom_id` mapping,
per-request outcomes + KNOWN-only usage, truncated -> UNCERTAIN,
owner-only result artifact. Both reuse their existing provider
adapter's auth headers/credential resolution and the capability +
allowlist gate; the Anthropic and OpenAI adapters now declare
`FEATURE_NATIVE_BATCH` (declaration alone never activates native:
the allowlist + executor construction are still required).

Authenticated client and operator HTTP cancellation routes dispatch the
executor-level provider cancellation methods for native Anthropic/OpenAI jobs
after authorization and durable intent recording. Provider failures return a
typed gateway error while the intent remains persisted for polling and
reconciliation. OpenRouter remains poll-only because it has no provider cancel
endpoint.

## Native provider coverage

| Provider | Capability declared | Executable path | Live qualification |
|---|---|---|---|
| OpenRouter | yes | `openrouter_executor.py` | not qualified against a live provider |
| Anthropic | yes | `anthropic_executor.py` | not qualified against a live provider |
| OpenAI | yes | `openai_executor.py` | not qualified against a live provider |
| FreeInference | no, intentionally | none | not applicable |

A declared capability is NOT an executable path: it tells the mode
resolver that the provider CAN serve a native batch. The executable path
additionally needs the operator allowlist, a real
`BatchExecutorAuthority` on the active generation, and a managed
credential for the exact provider/account. No provider has been
qualified against a live native batch API, so native batch traffic is
not production-promoted.

## Priced budget reservation/settlement (`budget.py`)

The handler constructs the executor with `estimate_micros=None`. That is
the DIRECT-CONSTRUCTION default, not a missing spend check: when no
explicit estimate is supplied, `reserve_batch_budget` derives a PRICED
estimate from the staged requests (`derive_batch_estimate_micros`). A
derived estimate needs a priced model, an estimated input size and an
explicit positive output ceiling; an unpriced model yields NO estimate,
which fails closed rather than reserving zero.

`reserve_batch_budget` atomically reserves a positive integer
`estimate_micros` (minimum priced) in the EXISTING `BudgetGuard`/spend
ledger before native submit -- no second ledger. Settlement: KNOWN
provider usage records the attempt in the existing ledger and releases
the hold; otherwise the estimate is retained as an uncertain liability
(`retain_liability`). Cancel/expire reconciles the KNOWN spent portion
and retains the remainder. A positive budget or a supplied guard
without a valid estimate fails closed typed. When `LOCUS_BATCH_BUDGET_USD > 0`
is configured, config validation permits it only under fail-closed durable
accounting prerequisites (`LOCUS_BUDGET_MODE=enforce`, `LOCUS_ACCOUNTING_MODE=durable`
with `LOCUS_LEDGER_PATH`, valid `LOCUS_PRICES_PATH`, and single-process
`LOCUS_PROCESS_COUNT=1`). Direct executor construction with a supplied guard
is also supported.

## Foreground headroom (`headroom.py`, `admission_state.py`)

Foreground headroom protects interactive traffic against exhaustion by background
batch requests. When enabled (`LOCUS_BATCH_FOREGROUND_HEADROOM_ENABLED=1`), protection is
enforced atomically in the admission controller across normal, degraded, and cooldown states:
- Background requests (`priority > 0`) are capped at `max(0, base - reserve)`, where base is
  `max_concurrent_global`, `degraded_max_concurrent`, or `cooldown_max_concurrent`. Under reduced
  capacity (e.g. base=1, reserve=1), background capacity drops to 0, reserving the remaining slot.
- Priority-0 (foreground) requests retain full access to base capacity.
- **Cooldown qualification**: While effective background limit calculates to zero during cooldown
  capacity, an active rate-limit cooldown window (`_is_in_cooldown()`) immediately applies
  `rate_limit_backoff` to new requests. Reserved capacity never overrides upstream provider backoff.
`ForegroundHeadroomGuard` also provides pre-submission callable and `.check()` validation
for native batch executors.

## Native batch polling supervisor (`supervisor.py`)

`NativeBatchSupervisor` is a process-owned supervisor that manages native batch background
polling and ensures clean, self-sustaining recovery across gateway restarts:
- Enumerates all resumable native jobs (`QUEUED` or `RUNNING` with an existing `upstream_batch_id`)
  via `store.list_resumable_native_jobs()`, avoiding pagination drift or arbitrary caps.
- **Recovery authorization & eligibility policy**: Re-validates client eligibility and permissions
  under the active generation's security policy. In authenticated mode, credential registration is strictly
  required: client must have an active static credential in `client_credentials` or an active (unrevoked) key
  in `client_key_store`. Permission grants (`_permission_sets` / `client_permissions`) are authorization
  rules and do NOT establish credential registration. If the key store is unavailable or unreadable when
  required, recovery fails closed (distinguishing unavailable from revoked). Explicit batch denials ("deny")
  and target provider/account permission denials via `executor.validate_enablement(job)` fail closed.
  Self-declared cooperative fallback is strictly prohibited.
- **Self-sustaining recovery loop**: Runs a background scanner (`start_recovery_loop`) with configurable
  scan interval, exponential retry backoff on failures, and a concurrency ceiling (`supervisor_max_concurrent_polls`).
  Transient executor unavailability or network poll failures recover automatically on subsequent ticks
  without requiring external invocations.
- **Lifecycle binding (startup, reload, shutdown)**: `runtime/batch_lifecycle.py` composes service and
  supervisor initialization/refresh over `BatchRuntimeOwner`. The batch service and recovery loop are initialized
  during gateway startup (`initialize_batch_runtime`) without requiring incoming HTTP traffic; initialization
  failures raise `RuntimeError` and fail gateway startup loudly (`parser.error()`). Configuration reloads
  (`reload_config`) use a bound adapter (`refresh_batch_supervisor`) that handles class/instance handlers
  cleanly, atomically updating the supervisor with the new generation and policy or stopping the recovery
  loop when batching is disabled. Gateway shutdown (`shutdown_runtime`) gracefully drains and stops
  supervisor threads within a bounded monotonic deadline before closing store and accounting ledgers.
- **Stale-thread tracking protection**: Dispatch threads explicitly untrack on completion (`untrack_poll`),
  and dead threads are automatically pruned (`_prune_dead_polls_locked`) before applying concurrency limits,
  preventing completed dispatch threads from exhausting recovery poll capacity.
- **Safe lock ordering**: Service publication occurs and the batch runtime owner's condition is released before
  supervisor recovery is invoked, eliminating cold-start deadlocks.
- Automatically resumes polling existing remote batch IDs in background threads without duplicate submission.
- **No duplicate native submission on recovery**: the recovery candidate
  set is `store.list_resumable_native_jobs()`, which selects only native
  jobs that ALREADY carry an `upstream_batch_id`. The supervisor only
  POLLS those ids; it never calls submit. A `SUBMITTING` job with no remote
  id reconciles to `UNCERTAIN` unless the store recorded an explicit retryable
  provider response (`submit_attempts > 0`); that proven non-execution case
  remains claimable within its retry budget. An ambiguous submission is never
  resubmitted.

## Wiring (still default-off)

The HTTP handler constructs a native executor only when capability +
allowlist + generation authority all pass (`build_native_executor`);
otherwise native submissions still answer 501. Control-list reads
surface `native_providers`, headroom enablement, `upstream_batch_id`,
and `submit_attempts` per job.

## Activation blockers and closed residuals

- **Durable budget reservation registry (closed)**: `batch_budget_reservations`
  table in SQLite store durably tracks active reservations across process restarts.
  Restart reconciliation (`reconcile_interrupted`) retains conservative liabilities
  on the `BudgetGuard` for `UNCERTAIN` jobs and marks `FAILED` jobs released.
  Executors resuming polling for `QUEUED` jobs rehydrate reservations to settle
  on completion into the ledger.
- **Foreground headroom guard (closed)**: `ForegroundHeadroomGuard` implements
  callable and `.check()` semantics, protecting foreground priority slots under
  saturated background load.
- **Batch budget configuration validation (closed)**: `LOCUS_BATCH_BUDGET_USD > 0`
  is accepted by config validation when wired to fail-closed durable accounting
  (`LOCUS_BUDGET_MODE=enforce`, `LOCUS_ACCOUNTING_MODE=durable` with
  `LOCUS_LEDGER_PATH`, valid `LOCUS_PRICES_PATH`, and single-process
  `LOCUS_PROCESS_COUNT=1`). Without these prerequisites, configuration validation
  rejects positive budgets closed at startup.
- **Live provider status**: Native batch executors (Anthropic, OpenAI) are
  synthetically qualified via loopback tests and fault injection; live provider
  execution remains unqualified.
