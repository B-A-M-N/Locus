# Gateway engineering contract

## Ownership

- `state_paths.py` resolves the service state, config and runtime locations.
  It does not create directories or own persistence; each database and
  credential store remains responsible for its files and permissions. An
  explicit `LOCUS_STATE_DIR` selects the service-wide state root while
  existing per-store overrides retain precedence.
- `control/profile.py` owns canonical operator deployment-profile resolution
  (`USER_SERVICE`, `SYSTEM_SERVICE`, `EXPLICIT_REMOTE`,
  `ISOLATED_QUALIFICATION`, `UNCONFIGURED`) so the CLI resolves one coherent
  endpoint, transport, expected service UID, and credential source; automatic
  system-service discovery fails closed with a configuration error rather than
  weakening peer-UID verification when the active-release descriptor is absent
  or invalid, and `REMOTE_HTTP` is explicitly rejected as unsupported.
  `control/active_release.py` owns the root-controlled active-application
  descriptor (`/usr/local/share/locus/active-release.json`), CLI protocol compatibility,
  PATH shadowing detection, and safe user-local CLI transition;
  `ops/locus_cli_launcher.py` uses `/usr/bin/python3` and enforces root-owned
  descriptor/application trust by default for `/usr/local/bin/locus`.
  `control/human_operator.py` owns the narrowly scoped `SO_PEERCRED`
  human-operator Unix-socket boundary (explicit UID/group allowlist,
  role-mapped permissions defaulting to `observe` + `operate`, fail-closed
  socket owner/group/mode verification, and sanitized audit logging)
  forwarding through `ControlServer.dispatch_authorized`
  without disclosing `status_secret` or broadening private state or Go
  authority socket access.
  `control/handlers.py::project_drain_state` owns the canonical drain-state
  projection (`draining` / `accepting` / `unknown`).
  `runtime/serving_readiness.py` exposes additive structural-vs-provider
  readiness fields (`serving_ready`, `admission_ready`, `authority_ready`,
  `provider_readiness`, `provider_health_configured`) while preserving existing
  top-level `ready` / `status` compatibility.

The gateway owns one local request lifecycle: validate and authorize the
caller, bind one runtime generation and destination, acquire bounded
admission, dispatch and supervise provider attempts, deliver a correctly
terminated response, then settle accounting and evidence. It does not own
provider inference or invent a substitute model.

- `runtime/coordinator*.py`: request plan, attempt ownership, retry decisions,
  and settlement. `coordinator_preparation.py` passes the pinned generation's
  config to the handler's route-resolution adapter and its principal resolver
  directly into production identity resolution; `gateway.config.resolve_route`
  remains the sole route-selection owner and handler config is a legacy fallback
  only. Preparation also owns the immutable legacy
  handler-binding snapshot used only when no runtime generation is installed.
  `runtime/request_scope.py` owns the request-scoped state
  bound at the `execute_coordinator_request` boundary (one scope per logical
  request; no second scope owner). `runtime/http_attempt_state.py` owns the
  typed per-attempt state sections behind a dict-shaped adapter that rejects
  unknown keys; it does not have a second untyped field store.
  The per-attempt tool-name stream translator is owned by the stream-parse
  section and is created, reset, and flushed through its explicit lifecycle
  methods; plain dictionaries remain supported for direct fixtures.
  Cross-section attempt transitions such as a successful downstream header
  commit belong on `HTTPAttemptState`, which updates each typed section; the
  wire writer reports the completed event through that transition.
  Before request planning pins its generation, `runtime/handler_request.py`
  reads the header deadline from `active_generation_config`; handler config
  remains a direct-fixture fallback.
  After planning, request-body size and read deadlines come directly from
  `RequestPlan.generation.config`; `handler.config` is used only by legacy
  direct-fixture calls without a pinned generation. Retry backoff uses that
  same pinned config through the attempt session. Downstream redaction,
  terminal guard classification, and fallback provider resolution also use
  that request config rather than a handler mirror.
  `runtime/coordinator_go_admission.py` owns the Go-mode initial health gate,
  half-open probe claim, authority acquire/queue wait, and ticket handoff;
  the credentials mixin retains logical RPM accounting, target derivation,
  mode selection, and Python admission compatibility.
  `runtime/coordinator_retry_admission.py` owns release-before-wait, retry
  backoff/cooldown handling, and retry-priority re-admission; the admission
  holder remains the ticket owner and the coordinator callback is a shim.
- `admission*.py`: bounded queueing, atomic reservations, capacity policy,
  and exactly-once release. `admission_coordinator.py` captures the
  controller's immutable initial verdict and capacity snapshot under the
  decision lock, then invokes diagnostic observers after `request_admission`
  releases that lock and before queue waiting; later promotion, timeout and
  cancellation remain separate outcomes. Diagnostic observations never alter
  the Python verdict or perform socket I/O under the shared admission lock.
  `admission_model_state.py` owns the bounded
  per-model admission maps (LRU, circuits, history) behind the controller
  facade: the controller remains the mutation authority; the state owner
  stores and bounds. `admission_route_state.py` owns route-circuit probe
  claim identity and exactly-once slot release; the controller supplies its
  shared condition lock around each transition.
  `admission_target_failure_ledger.py` owns the bounded recent-failure
  timestamps used to decide whether every configured target
  in a shared scope has failed within the active window. The controller
  supplies the shared lock, current membership, clock, and window; success and
  generation reconciliation clear/prune through the ledger interface.
  `admission_target_scopes.py` owns stored bounded, immutable configured target
  membership and ineligible-scope markers. The controller derives membership
  from the pinned registry, reconciles the owner under the shared lock, and
  exposes immutable snapshots through its facade.
  `admission_target_pauses.py` owns per-target cooldown deadlines and reasons;
  the controller injects the same lock and exposes pause/clear/read/prune
  operations. Model-wide pauses remain controller-owned.
  `admission_client_totals.py` owns bounded historical request totals and
  eviction folding; reservation rollback uses its full ordered checkpoint so
  a failed admission cannot lose an evicted client's contribution. Live
  in-flight and queued-client counters remain admission-controller state.
- `runtime/drain_coordinator.py` owns the drain sequence, and
  `runtime/recovery_control.py` owns recovery control operations; the
  readiness and deployment-activation invariants below name their behavior,
  these modules own the state transitions.
- `deployment/journal.py` owns typed deployment states and durable transaction
  persistence and journal compare-and-swap locking, including immutable
  pre-activation unit snapshots retained
  beside advancing live-unit evidence so rollback can identify the prior
  process; older journals without those snapshots remain readable but cannot
  authorize a guessed recovery. `deployment/preflight.py` owns candidate and
  endurance evidence plus wheel-provenance validation; `deployment/staging.py`
  owns immutable application staging and verifies the gateway launcher,
  matching gateway/dashboard unit templates, dashboard assets, migration
  utility, qualified wheels, console scripts, and deployed-artifact manifest.
  Its release venv uses a Python 3.9+ interpreter whose executable and base
  prefix remain accessible with `ProtectHome=yes`; the staging CLI's
  `--python` option selects an explicit service-accessible interpreter;
  `deployment/host_preflight.py`
  owns read-only active-unit, process, scope-aware unit identity,
  authenticated receipt, manifest, systemd daemon-reload freshness, and
  gateway-status authentication evidence;
  `deployment/systemd.py` binds daemon reload and restart to an explicit
  manager scope; it checks the journaled process, loaded candidate command,
  and fresh post-action evidence, and never changes scope or escalates
  privileges implicitly; `deployment/systemd_activation.py` composes those
  operations with approved paused overrides and private rollback checkpoints,
  reconciling prior or candidate process identity before restore;
  `deployment/readiness.py` binds paused admission evidence to authenticated
  status, expected process PID, and a verified release manifest;
  `deployment/locking.py` owns the shared interprocess execution lock used by
  upgrade/recovery effects and terminal journal reconciliation;
  `deployment/state_migration.py` owns content-free inventory validation
  (deriving paths from effective serving systemd/env configuration without
  reading secrets), transaction-bound writer-quiescence receipts, SQLite-online
  snapshots, immutable state verification, canonical service destination
  mapping, no-overwrite apply/restore, and state-preserving rollback after
  post-cutover writes. Applying copies rather than consumes the verified
  snapshot so the original remains rollback evidence; rollback after candidate
  writes captures live authoritative state forward instead of overwriting newer
  accounting or revocation records with a pre-cutover snapshot.
  `ops/migrate_locus_state.py` is its CLI and requires the same deployment
  execution lock for mutations;
  `ops/deploy_locus.py` owns unprivileged deployment planning, host baseline
  capture, and legacy-reconciliation prechecks; `ops/locus_deploy_executor.py`
  (installed as root-owned `/usr/local/sbin/locus-deploy`) owns the single
  bounded, stdlib-only, idempotent privileged execution boundary and
  independently verifies candidate artifacts without executing candidate Python
  as root; `ops/qualify_system_go.py` owns parameterized UID-997 private
  system-service Go qualification (refusing installed authority sockets) and
  read-only installed-authority readiness verification;
  `deployment/transaction.py` owns upgrade
  ordering and rollback coordination over injected host operations. It journals
  `CHECKPOINTED` before ingress drain, and rollback readback must prove the
  prior release is paused before resume;
  candidate authorization is journaled in `ACTIVATION_AUTHORIZED` before
  resume can occur, so recovery can distinguish a paused verified candidate
  from one authorized to serve;
  `deployment/admission_fence.py` delegates ingress blocking to the
  authenticated control socket and records bounded drain evidence without
  owning admission state.
  PREFLIGHT records the planned release ID, commit, and target path; staging
  pins the complete artifact identity before the journal can enter `STAGED`.
  Deployment controllers record intent before external actions;
  `ops/deployment_recovery.py` and `ops/stage_release.py` remain compatible
  entry points over these owners.
  `deployment/activation.py` owns paused candidate override rendering and
  atomic publication while retaining only approved systemd credential-source
  directives, plus private rollback checkpoints that keep original override
  bytes out of the transaction journal; it does not authorize activation or
  coordinate service scopes.
  The system-scope `locus-gateway@.service` and
  `locus-dashboard@.service` templates bind both processes to the same
  immutable application release ID under
  `/usr/local/share/locus/applications/`; they must not follow the separate
  Go-authority `/usr/local/share/locus/current` pointer. Gateway and dashboard
  have separate UIDs and state roots. The dashboard receives only the
  gateway's status credential through `LoadCredential=` and reads sanitized
  request logs through the dedicated `locus-logs` group; it is not a member of
  the gateway's authority-socket access group.
- `deployment/service_profile.py` validates the explicit private-gateway
  service contract: loopback bind, hardened authenticated clients, operator
  status credential, explicit trusted-proxy CIDRs, and an HTTPS ingress
  declaration limited to inference route families. `ops/probe_external_ingress.py`
  checks that deployed ingress serves model catalogs and blocks internal
  control and credential routes; it does not send inference traffic.
- `runtime/operator_verification.py` owns release-alignment checks and the
  read-only `locus doctor` projection, including separate OpenCode Go and Zen
  managed-credential evidence; it reports absent or truncated evidence as
  unknown instead of inferring health from transport success. Gateway/dashboard
  release labels and deployed-artifact digests are separate checks; the
  dashboard reports a digest only when its release manifest verifies. The
  dashboard HTTP boundary rejects authenticated control mutations unless its
  verified release label and artifact digest match the gateway's verified
  deployment receipt. Unknown identity evidence fails closed in installed
  mode; explicit `--dev` is the local development exception.
  authenticated status endpoint in `runtime/operator_control.py` owns live
  broker-resolution evidence, using the gateway's typed resolver and exposing only authorization
  state plus verified authority identity, never the socket path. Its status
  also projects content-free active and queued counts from the Go serving
  authority for deployment drain verification; missing controller counts
  remain unknown instead of becoming zero. The control socket resolves the
  serving runtime from `server.application.runtime` and passes it to the
  status and capacity-report owners; handler runtime mirrors are compatibility
  fallbacks only when no application is attached. An attached application
  whose runtime is missing yields empty/unknown serving projections and must
  not read handler runtime, config, controller, sidecar, override, or audit
  mirrors. Capacity-control intent and outcome records use that serving
  `Runtime.audit_log`; the handler audit mirror is a fallback only for direct
  legacy fixtures without an attached application. Missing active audit
  ownership fails the mutation closed.
- `runtime/operator_status.py` owns bounded per-environment status and
  accounting-posture projections, the editable settings allowlist/mutability
  projection, JSON-ready conversion, and composition of the authenticated
  status read model over explicit live-owner inputs. The control handler
  retains the status credential gate, active-generation resolution, and HTTP
  response framing; it obtains admission status and the per-environment map
  from that active generation. Handler controller mirrors are a fallback only
  for direct legacy fixtures without a generation. Request-telemetry health
  is read from the same serving runtime's request-log sink; handler log
  handles are compatibility fallbacks only when no runtime is attached.
- `runtime/operator_control.py` resolves the active generation's
  `CredentialManager` and serves `locus credentials list` through the
  authenticated local control socket. `runtime/operator_status.py` owns the
  bounded, secret-free credential-row projection; the CLI never reads
  credential storage directly.
- `runtime/operator_keys_cli.py` owns application-key CLI context selection,
  mutation confirmation, and command workflows. `operator_cli.py` retains
  parser registration and top-level dispatch and injects its compatibility
  seams; key policy and persistence remain in `ClientKeyAdministrationService`
  and the credential store.
- `runtime/operator_provider_inventory.py` owns the safe read-only inventory
  for `locus providers list`, joining serving configuration and credential
  capability snapshots without contacting provider APIs or exposing secrets.
- `locus config validate --config PATH` loads TOML with startup precedence and
  calls `gateway.config.validate_gateway_config`; it does not initialize a
  runtime or establish deployment readiness.
- `runtime/recovery_control.py` receives the worker recovery claim's serving
  runtime from operator-control composition; handler runtime state is a
  direct-fixture fallback only.
- `runtime/serve.py` closes the active generation's admission controllers at
  process shutdown; handler controller mirrors are used only when no runtime
  generation exists. Startup returns the composed runtime to the CLI, which
  passes it explicitly to the serve loop; process lifecycle and
  `GatewayApplication` construction do not resolve the runtime from handler
  mirrors. `runtime/serve.py` also creates and closes the process request-log
  sink on `Runtime.request_log_sink`; request handlers resolve it through the
  serving application. `WatchedLogFile` owns synchronized append/rotation and
  shared sink health. Handler log handles are direct-fixture fallbacks only.
  Startup configuration provenance is pinned on that runtime and is
  the source for production SIGHUP reloads and Muse catalog diagnostics;
  handler copies remain compatibility fallbacks for direct fixtures.
  SIGHUP reload enablement is selected from that runtime's manager,
  and the callback receives the same runtime explicitly for reload preparation
  and publication; handler manager mirrors cannot enable or disable production
  reload. Direct reload fixtures may still use handler bindings as a
  compatibility fallback. Interactive shutdown waits resolve their
  cancellation signal from the serving application first, with handler runtime
  fallback reserved for direct fixtures.
- `runtime/client_key_admin.py` owns transport-independent application-key
  administration orchestration and is the shared CLI/HTTP facade.
  `credentials/client_key_rotation.py` owns exact-key selection, current
  grant revalidation, and rotation/retirement orchestration behind that
  facade; it never owns verifier persistence or journal transactions. Its
  policy preview is read-only and does not
  initialize the verifier store; creation revalidates the same policy before
  calling that canonical store. `plan_create` is a read-only prerequisite
  projection of missing route grants, model grants, explicit application
  permissions and quota principals; it does not publish settings or open the
  key store. The dashboard must require a fresh preview and confirmation
  before creation, while the CLI reloads and compares its policy after
  confirmation. `runtime/client_key_controller.py`
  owns the authenticated application-key HTTP protocol and error mapping;
  the handler mixin retains shared endpoint dispatch and response framing.
  The optional `staged` rotation field is a strict JSON boolean; malformed
  truthy values are rejected before the key service or store can mutate.
  When staged-rotation retirement reports an uncertain commit, the CLI rereads
  the store and shared rotation projection; it reports visible retirement
  with uncertain durability only when the predecessor and successor lineage
  confirm commit. It never retries the proof-bound mutation, and an
  inconclusive reread instructs the operator to refresh status before retrying.
  A key's operator label (`name`) is distinct from its configured
  authorization/quota owner (`principal_id`); legacy keys default that owner
  to their prior name, and rotation must keep it stable. `rotation_id` records
  the operation that introduced each successor key; legacy linked records use
  a deterministic migration ID.
  `runtime/client_key_targets.py` projects the suggestion lists from the active
  generation's router and credential eligibility; these options do not grant
  access, and issuance preview still validates the requested scopes.
- `runtime/credential_controller.py` owns the authenticated HTTP protocol for
  managed credential status and external-revocation reconciliation.
  `CredentialManager` remains the sole credential and lifecycle state owner;
  provider capabilities are resolved from the active runtime generation.
- `credentials/capability_inventory.py` owns the read-only per-provider,
  per-account credential capability projection. Provider API validation,
  creation, and upstream revocation stay distinct from Locus-local exact
  version activation, lease draining, local revocation, and reconciliation.
  Its evidence comes from the active manager status snapshot and excludes
  credential values and secret references.
- `providers/opencode_go_usage.py` owns the fixed, bounded OpenCode Go
  account-usage request and allowlisted meter projection. Its authenticated
  controller selects only an active managed Go account from the serving
  generation, holds the exact Go credential lease through the request, and
  exposes the snapshot only through the dashboard session plus gateway status
  credential. It never accepts a provider URL or secret, checks no Zen or
  application credential, and never relays upstream headers or error bodies.
- `runtime/route_policy_controller.py` owns the authenticated HTTP protocol,
  body validation, and error mapping for route enable/disable requests.
  `credentials/route_state.py` remains the sole route-policy mutation owner;
  handler dispatch and shared response framing remain in the handler mixin.
  Static route-enable flags use the same canonical-first `LOCUS_*` resolver
  for dispatch authorization, enable readback, and route status; FI-prefixed
  spellings remain compatibility aliases.
- `runtime/control_auth.py` owns status-credential header selection and
  constant-time comparison against the active config. Protected HTTP
  controllers share it; handler methods may remain compatibility wrappers.
- `runtime/reload_controller.py` owns the authenticated configuration-reload
  HTTP protocol and outcome mapping. On a serving request it resolves the
  active generation, `ConfigManager`, `GatewayRuntime`, and audit log through
  `server.application`; handler mirrors are compatibility fallbacks for
  direct fixtures. `ConfigManager` validates/installs candidates and
  `GatewayRuntime` remains the generation prepare/publication authority; the
  handler keeps dispatch and shared response framing. The shared
  `active_generation_config` helper follows the same application-first rule.
- `config_document.py` owns digest-checked atomic edits to the canonical TOML
  model declarations. It appends only explicit model bindings, validates the
  full candidate through `build_config_from_file`, and preserves unrelated
  source text, secret references, file ownership, mode, and extended
  attributes. A durable source update is committed through
  `Runtime.install_generation(source_commit=...)` inside the same manager
  generation-CAS transaction; callers must prepare the candidate generation
  before committing the document. The directory lock is advisory, so every
  in-process writer must use this owner; out-of-band edits are detected when
  they precede the digest check but are outside the cross-process lock
  guarantee.
- `runtime/opencode_catalog_controller.py` owns operator-triggered OpenCode
  catalog reads and explicit selected-ID synchronization. Sync re-fetches the
  account catalog, requires the current config generation and source digest,
  and sends only selected catalog IDs through the canonical config document
  and runtime generation transaction. Catalog visibility remains distinct
  from provider entitlement and executable authorization.
- `dashboard_batch_controller.py` owns dashboard batch-route orchestration
  after the dashboard session gate. It receives proxy, body, origin, content
  type, and audit operations explicitly; the dashboard handler retains
  authentication and HTTP framing, and the gateway remains the batch authority.
- `batch/result_artifacts.py` owns bounded owner-only result-artifact table
  operations through the canonical `BatchJobStore` connection factory and
  write lock; job lifecycle and transaction-coupled staged-payload cleanup
  remain owned by `batch/store.py`.
- `batch/budget_reservations.py` owns durable batch budget reservation row
  mapping and SQL on caller-owned SQLite connections. `batch/store.py` remains
  the sole owner of schema, connection creation, write locking, and transaction
  boundaries, including compound reservation/job transitions. Restart and
  replay restore existing in-memory exposure through `BudgetGuard.restore_hold`;
  batch code does not reach into the guard's private hold state.
- `batch/budget_recovery.py` owns restart reconstruction of retained,
  inconsistent, and active batch reservation exposure in the accounting
  authority. It uses the caller's transaction and reservation repository;
  `batch/store.py` retains job-state classification/transitions, lock,
  connection, and commit/rollback ownership.
- `batch/schema.py` owns batch table/index DDL, schema-version metadata, and
  forward-only migrations; `batch/store.py` retains database path, connection,
  permissions, lock, and transaction lifetime.
- `batch/payload_repository.py` owns staged-payload table SQL on caller-owned
  SQLite connections. `batch/payload_access.py` owns trusted executor authority,
  the `SUBMITTING` gate, owner-only access checks, and expiry/decoding policy
  on a single caller-owned transaction snapshot. `batch/payload_staging.py`
  owns staged payload size/TTL/owner/state/manifest policy within a store-owned
  transaction. `batch/store.py` retains connection, lock, transaction, and
  atomic job-plus-payload submission ownership.
- `batch/submission_replay.py` owns exact replay versus idempotency-conflict
  policy for both submission paths; `batch/store.py` retains transactions,
  uniqueness-race recovery, durable writes, and job retrieval.
- `batch/submission_flow.py` owns the shared post-validation application flow
  for client and operator batch submissions, including early limit feedback,
  immutable per-submission staging policy, durable service invocation, and
  typed failure mapping. Routes retain authentication, identity/generation
  binding, executor eligibility, parsing, and HTTP response framing. Operator
  route validation pins one serving generation and uses its configured
  environments; handler mirrors are fallback only without a serving app.
- `batch/submission_envelope.py` owns shared batch-body UTF-8 JSON decoding and
  top-level object validation for client and operator submission. Handler
  authentication/framing and `batch/submission.py` domain validation remain
  with their existing owners.
- `batch/recovery.py` owns interrupted-job lifecycle reconciliation and
  liability restoration over a store-owned SQLite transaction. `store.py`
  retains lock, connection, transaction/retry, and commit ownership; recovery
  writes share the same transaction through the existing payload and
  reservation repositories.
- `batch/terminal_retention.py` owns the coordinated terminal-job and expired
  artifact/payload pruning order on a store-owned transaction; payload and
  artifact row SQL stays in repositories, while terminal job selection/deletion
  stays in the retention owner.
- `batch/job_transitions.py` owns the unconditional and compare-and-transition
  job-state SQL plus terminal staged-payload cleanup policy on a caller-owned
  SQLite connection. `BatchJobStore` keeps its canonical write lock,
  connection, transaction, retry, and commit/rollback boundaries.
- `batch/results_repository.py` owns serialized per-request result row SQL and
  full result-set replacement on caller-owned connections. Serialization,
  hydration, locking, and transaction boundaries remain in `batch/store.py`.
- `batch/job_queries.py` owns read-only job selection, filtering, pagination,
  and count SQL through injected store query/hydration callbacks. The store
  retains its canonical connection, hydration, and public API; the query owner
  has no mutable database state.
- `batch/job_projection.py` owns the allowlisted, content-free client/operator
  list and detail projections, including the bounded result window. The HTTP
  handler retains auth, job ownership checks, store reads, pagination, and
  response framing.
- `batch/runtime_policy.py` owns the strict `GatewayConfig`-to-batch-runtime
  settings projection used by HTTP, lifecycle, and executor paths. Per-job
  submission staging policy remains separately owned by `batch/policy.py`.
- `batch/native_executor_factory.py` owns native batch executor eligibility
  and construction from a pinned generation, normalized policy, and injected
  service resolver. It also owns the fail-closed binding of native batch
  headroom to the serving generation's physical capacity authority. Routing,
  service lifecycle, credentials, and permit settlement remain with their
  existing owners; the HTTP mixin supplies request/dispatch context only.
- `batch/item_executor.py` owns one gateway-managed batch item's pinned
  admission, provider execution, result classification, and exactly-once
  permit/ticket/provider-slot settlement. `ManagedBatchRunner` retains job
  claiming, bounded scheduling, durable result writes, usage aggregation, and
  terminal transitions; its `_run_one` remains a compatibility adapter.
- `batch/submission_attempt_state.py` owns conditional submission-claim and
  explicit retryable-submit count SQL on the store's transaction; the store
  retains connection, lock, transaction, commit, and hydration ownership.
- `batch/submission_limits.py` owns shared ordered early-rejection checks for
  client and operator batch submission. HTTP handlers retain status/error
  framing; atomic capacity enforcement remains in the service/store path.
- `batch/pending_cancellation.py` owns the local-cancel protocol after
  rechecking state and mode under the transaction. It coordinates the job,
  staged payload, result artifact, and budget reservation through the shared
  `BatchJobStore` connection and repositories; native queued work remains in
  the cancellation-request path.
- `batch/cancellation_request.py` owns the state/mode predicate and conditional
  flag update for native queued or submitting/running/uncertain jobs. The store
  retains the transaction; terminal and not-yet-dispatched rows cannot be
  changed by a stale cancellation request.
- `batch/cancellation_dispatch.py` composes already-authorized HTTP cancellation
  with native Anthropic/OpenAI executor cancel calls after the durable flag is
  set. It keeps provider failures typed and never clears ambiguous intent;
  OpenRouter cancellation remains polling-only.
- `runtime/batch_lifecycle.py` composes batch-service initialization at
  startup and supervisor refresh at reload. `runtime/batch_runtime_owner.py`
  owns each Runtime's provider-capacity registry, batch service and supervisor
  state, restart reconciliation, and bounded shutdown. The same registry is
  injected into generation publication and managed execution, so ceilings and
  active reservations survive reloads without being shared by separate
  Runtime instances. The class-level registry facade is for direct legacy
  callers only. `Runtime` carries the owner; the
  lifecycle adapter and handlers invoke it without owning lifecycle state. The
  store remains the durable job authority and the supervisor remains the
  polling-thread owner. Production batch handlers
  resolve this owner and publication readiness from
  `server.application.runtime`; request services use the request-pinned
  generation, and handler/runtime mirrors are fallback only for direct legacy
  fixtures without an application. Operator batch submission resolves its
  principal resolver from that serving generation; a missing resolver on an
  attached application fails closed and never falls back to a handler mirror.
- `runtime/go_override_lifecycle.py` owns operator Go capacity override
  transactions (set/clear/expire/reconcile, durable intent before
  publication, RECONCILE_REQUIRED on uncertain outcomes). Its publication
  and the generation publication coordinator's Go-policy effect serialize
  on the same runtime publication lock: double publication is benign (each
  publishes the full merged policy with verified readback), interleaving is
  not. `reconcile_pending` is wired there: after the coordinator's
  publication succeeds with a verified readback, it retires every
  RECONCILE_REQUIRED marker (the enforced caps provably equal the
  reconciled durable intent -- the settling evidence the transaction
  contract names). Retirement is bookkeeping and never fails the
  publication; a FAILED publication keeps the markers pending. The owner
  receives the serving runtime at control-plane setup and registers itself
  there
  (`runtime._go_override_lifecycle`).
- `runtime/generation_publication.py` is the ONE sequencer for startup and
  reload generation effects (Go policy, admission, credential identity,
  health adoption, route-set synchronization, and batch capacity) and their
  fail-closed latch; the publication-failure invariant below is enforced
  there.
  `runtime/publication_plan.py` owns the immutable, validated input contract
  prepared before generation installation; only the sequencer applies it.
  `runtime/publication_errors.py` owns the shared typed publication error so
  the sequencer and composition root keep a one-way import relationship.
  `runtime/publication_results.py` owns bounded effect outcomes; the readiness
  projection exposes only effect ID, state, and safe failure code.
- `runtime/request_admission_binding.py` owns request-time admission-controller
  lookup from a pinned generation, with compatibility fallbacks for direct
  legacy fixtures; `handler_request.py` exposes the handler adapter.
  Runtime publication updates the generation-owned controller map but does not
  write the redundant primary `admission_controller` service mirror. Direct
  fixtures may still supply that legacy fallback explicitly.
- `runtime/application.py` owns the immutable application reference attached
  to the serving HTTP server. Production request coordinators receive that
  reference explicitly at construction and pin its runtime generation; request
  credential leasing, principal resolution, health probes, operational status,
  and request telemetry read their services from the pinned or published
  generation and do not depend on handler mirrors. Directly constructed legacy
  fixtures may still use handler bindings; reload and shutdown checks treat an
  attached application as authoritative and do not fall back to stale handler
  mirrors when its runtime is absent. A default `PrincipalResolver` is created
  per handler instance. The handler class may retain only a `None`
  resolver sentinel or an explicit legacy fixture override, never a mutable
  default resolver instance.
- `providers/` and `transport*.py`: provider request/response semantics,
  transport deadlines, and connection reuse.
- `runtime/http*.py` and `streaming*.py`: HTTP delivery, SSE semantics,
  precommit, cancellation, and terminal evidence.
- `dashboard_client_keys_controller.py` owns dashboard-side client-key route
  validation, proxy mapping, schema projection, and audit construction; it
  receives the authenticated actor from the dashboard handler and owns no key
  state. `dashboard_client_key_usage.py` reads the latest observed successful
  application-key version use from the sanitized telemetry index; a missing
  hit remains unknown because the index has no proven lifetime coverage
  boundary. The index persists detected copy-truncation as incomplete history,
  and the projection refuses to show potentially stale use evidence in that
  state.
  It never writes verifier state or touches the inference path.
- `dashboard_server.py` owns bounded dashboard connection and SSE slots,
  saturation responses, handler-thread cleanup, and shutdown gating; dashboard
  route and business behavior remains in the handler/controllers.
- `dashboard_batch_projection.py` owns the bounded live batch summary. It
  consumes gateway batch and authenticated status payloads; effective budget
  configuration and accounting posture come from the serving gateway, never
  the dashboard process environment.
- `dashboard_credential_controller.py` owns dashboard-side managed-credential
  status projection, safe provider/account row joins, and external-revocation
  reconciliation validation, gateway-path mapping, and audit outcome mapping;
  `CredentialManager` remains the credential and lifecycle state owner.
- `dashboard_route_controller.py` owns dashboard-side route-action validation,
  gateway-path mapping, and audit outcome mapping; `credentials/route_state.py`
  remains the route-policy mutation owner.
- `dashboard_operator_read_controller.py` owns allowlisted status, capacity,
  policy, and editable-settings projections from gateway responses; it owns
  no policy or capacity state.
- `dashboard_opencode_go_usage_controller.py` owns the dashboard account
  selector and gateway-path mapping for the OpenCode Go usage snapshot; the
  gateway's authenticated usage controller owns account selection and the
  upstream read.
- `dashboard_assets.py` owns allowlisted dashboard CSS, JavaScript module, and
  font path resolution, file reads, and content types; the HTTP handler keeps
  the session gate and response framing.
- `dashboard_modules/opencode_console.js` owns explicit OpenCode Go usage and
  Go/Zen model-catalog account selectors, request actions, and safe display.
  It makes no automatic upstream calls; `credentials.js` retains managed-key
  lifecycle and application-key administration.
- `dashboard_auth.py::DashboardAuthController` composes the canonical admin
  account store, bounded login limiter, and server-side session store for
  login/logout transitions and revision-bound session checks. The dashboard
  handler retains origin/content-type/body validation, HTTP status mapping,
  and secure cookie serialization.
- `accounting/` and `runtime/http_budget.py`: usage provenance, spend
  preflight, attempt recording, and uncertain-liability recovery.
- `observability/logging.py` owns the process-level health snapshot attached
  to the shared request-log sink; handler failure flags remain request-local.
  Authenticated status reads the sink snapshot so later requests can report an
  earlier write failure and subsequent successful writes can clear it.
- `observability/` owns runtime evidence. `dashboard*.py` owns the local
  operator UI and its session gate; `DashboardData` composes endpoint responses.
  `dashboard_record_projection.py` owns the pure allowlisted and secret-safe
  projection from untrusted finalized log records into request/attempt rows;
  `dashboard_index.py` retains event-vs-request classification, SQLite schema,
  migrations, ingestion transactions, completeness, and query ownership.
  `dashboard_provider_data.py::DashboardProviderData`,
  `dashboard_cache_data.py::DashboardCacheData`, `DashboardAttributionData`,
  `DashboardMuseActivityData`, `DashboardDiagnosticsData`,
  `DashboardTimeseriesData`, `DashboardRequestHistoryData`, and
  `DashboardOverviewMetricsData` project focused views from the index. The
  `DashboardTelemetryController` owns bounded telemetry-route query parsing,
  projection dispatch, source-selection callback sequencing, provider
  credential attachment, and local error mapping after the handler's existing
  session gate. `dashboard_telemetry_source.py` owns the active `DashboardData`
  reference and gateway-source match evidence; the handler retains
  authentication and HTTP framing.
  `dashboard_live_snapshot.py` composes gateway status/liveness/readiness,
  batch projection, the selected telemetry snapshot, and safe credential
  attachment. `DashboardLivePublisher` retains refresh, cache, and SSE
  lifecycle ownership.
  `DashboardSettingsController` owns settings/policy mutation schemas,
  provider-limit merge against the fetched generation, reload forwarding, and
  audit construction; the handler retains host/session/origin/content-type
  checks, bounded body reading, and shared response framing. The gateway remains
  the configuration and publication authority.
  overview-metrics owner handles telemetry-only request/outcome rollups and
  trailing-minute request volume; cross-source overview composition remains
  with `DashboardData`. The request-history owner handles bounded page
  queries, cursor validation and advancement, and full-envelope byte budgets;
  `DashboardData` retains range ingestion, shared filters, and envelope
  composition. `dashboard_request_projection.py` projects request summaries,
  `dashboard_settled_history.py` projects bounded settled-request history, and
  `dashboard_cache_data.py` owns cache evidence state/coverage/reuse projections
  and duplicate-row normalization. It receives the index and the canonical
  identity encoder/decoder explicitly; it does not define a parallel filter or
  identity policy.
  `dashboard_provider_data.py` owns joined provider outcome, latency, readiness,
  metadata-probe, and route-runtime projections, including the bounded latency
  sample and nearest-rank percentiles. It receives the canonical identity
  encoder from `DashboardData`; endpoint filtering and envelope composition
  remain in `DashboardData`.
  These readers use the same `SQLiteTelemetryIndex`, which remains the sole
  indexed data owner.
  Credential rotation, route toggles, and generation reloads must delegate to
  their existing credential, route-state, and runtime-publication owners.
- The operator UI's front end is an ES module graph. `dashboard.js` is the
  composition root: it owns the view router, the refresh loop, the session
  flow, and the event bindings. `dashboard_modules/` owns one focused module
  per surface, and `dashboard_modules/state.js` owns the single shared state
  object plus the shared rendering primitives -- there is no second state
  owner. The module graph is acyclic: panels reach the router and the refresh
  loop only through the late-bound `app` hooks the entry assigns, and no
  module imports the entry. The modules ship as package data and the server
  serves them from `/static/dashboard_modules/<name>.js` beside the entry
  script; the entry path and that route are the deployment contract.
- The capacity plane's owners: `runtime/go_capacity_transport.py` owns the
  wire (socket, timeout, framing, stable op IDs, read-only views),
  `runtime/capacity_authority.py` owns the shared authority interface, request
  and result types, mode selection/pinning, and factory;
  the factory selects the Go client from the serving application runtime.
  If an application exists without a runtime, it never selects a stale
  handler client; the shared Go transport remains the only factory fallback.
  `runtime/capacity_report.py` likewise treats an attached application with
  no runtime as an empty/unknown projection rather than using stale handler
  controllers or clients.
  `runtime/python_capacity_authority.py` owns the local Python adapter without
  admission state,
  `runtime/go_capacity_client.py` owns the WORKER role's admission
  protocol, and `runtime/go_acquire_coordination.py` owns its pending
  single-flight coordination under the worker's shared state lock.
  The pending map stays private to `AcquireCoordination`; the worker client
  must not retain or expose a mutable alias to it. Tests seed or settle an
  in-flight marker through the owner's `reserve()`/`complete()` contract.
  `runtime/go_acquire_workflow.py` owns the acquire RPC, policy-generation
  retry, and ambiguous-operation reconciliation policy through explicit
  callbacks to the worker's existing transport and state owners.
  `runtime/go_acquire_lifecycle.py` owns cached replay validation, adoption
  of reconcile-proven grants, local ticket winner selection under that lock,
  and losing-grant compensation policy outside the lock through injected
  release/cancel/observe/retain callbacks. `runtime/go_ticket_lifecycle.py` owns queued
  ticket waiting/cancellation, promotion reconciliation, release, renewal,
  and live-handle winner selection using that same lock/map and explicit
  transport, observation, and liability callbacks.
  `runtime/go_ticket_observations.py` owns read-only reservation and queue-
  ticket observation and fail-closed settlement verification over the worker's
  existing RPC transport; it owns no ticket map or lock.
  `gateway/runtime/go_liability_state.py` owns bounded liability records and
  pre-acquire ownership slots: every side-effecting acquire reserves a slot
  before the RPC, the slot follows its ticket, and an ambiguous ticket either
  converts that same slot into a liability or remains in the reserved owner.
  Terminal settlement releases only the exact ticket's slot or converted
  liability; liability handoff releases it only after recipient acknowledgment.
  `runtime/go_operator_client.py` owns the OPERATOR role's mutations,
  `runtime/go_liability_state.py` owns the unresolved-liability
  records, `runtime/go_liability_journal.py` owns the durable journal, and
  `runtime/capacity_registry.py` owns the per-(role, domain) client cache.
  Startup recovery claims reservation IDs through
  `GoCapacityAuthority.liability_snapshot()`; `composition_go.py` must not
  read the worker client's private liability map or lock. A module never
  reaches into another owner's state: it uses that owner's public contract.

## Binding invariants

- A request uses one pinned generation and one bound provider/account/model
  target. A rejected configuration candidate cannot alter the active one.
- Production request handlers resolve admission controllers from their pinned
  `RuntimeGeneration`; they do not mirror controller maps or the primary
  controller onto the request handler. Direct legacy fixtures retain their
  compatibility binding path, and fresh control-plane handlers continue to
  use the publication-owned compatibility views.
- Request identity resolution, authentication throttling, authorization, and
  rate limiting use the pinned generation's `principal_resolver`; the handler
  resolver remains only as a legacy-fixture fallback.
- Managed credential leasing and credential controls use the active generation's
  manager; publication does not mirror it onto the handler class. Direct
  handler fixtures without a runtime generation may use the compatibility
  fallback.
- Request telemetry and production health/status projections use the
  generation's `operational_views` and `health_service`; publication does not
  mirror those services onto the handler class. Direct fixtures without a
  serving application may use compatibility bindings.
- Provider auth-scheme and stream-terminal decisions use the adapter and
  opt-in flag from the request's pinned generation; handler adapter mirrors
  are consulted only by legacy fixtures without a pinned generation.
- Lifecycle retry-policy selection uses `lifecycle_v2` from the request's
  pinned generation; the handler flag is a fallback only when constructing a
  direct legacy fixture generation.
- Outbound plaintext, insecure-auth, and connection-reuse policy is pinned
  from the request's `RuntimeGeneration`; publication must not mirror these
  security-sensitive policy fields onto the handler.
- Request-time credential passthrough policy comes from that request's pinned
  generation config; mutable handler config is only a compatibility fallback
  for legacy plans without a generation. HTTP timeout and max-attempt settings,
  retry deadlines, runaway-fuse policy, stub retry budgets, and output-cap
  defaults and the interactive precommit deadline likewise come from
  `plan.generation.config`; the output cap used for budget preflight must equal
  the cap sent upstream. Response body limits, first-byte/read-idle timeouts,
  SSE read size, wire-level SSE frame cap, downstream write timeout,
  input-policy thresholds, context estimate parameters, request size
  classification, and trusted-proxy CIDRs use that same request config.
  Per-request runaway-guard bridges also receive the plan's generation config
  and are created once per logical request.
- Runtime publication stamps the active admission controllers with their
  generation under the controller lock. Python rejects a physical attempt
  stamped for an older runtime generation, matching the Go authority fence.
- A capacity-mode pin belongs to one logical request. The admission handler
  releases it when admission rejects or fails before a holder is created; an
  admitted holder receives the plan's logical request ID even when no shared
  budget ticket exists, and releases the pin at terminal settlement.
- Authorization and destination checks complete before upstream dispatch.
  Client control headers and locally managed credentials never flow upstream.
- Ordinary HTTP endpoints never receive reusable provider secret material.
  The dashboard may collect an operator-entered key in browser memory and
  initiate a native-messaging handoff to the credential recipient's local
  Unix socket, authenticated with numeric `SO_PEERCRED` UID allowlisting.
  The provider key must not be serialized into dashboard HTTP requests;
  application-key issuance remains a distinct client-facing operation.
- Admission acquisition is atomic across enabled levels and every acquired
  reservation has one accountable release. A denial or exception cannot leak
  capacity or decrement a level that was not acquired.
- Admission telemetry distinguishes total acquisition time
  (`admission_wait_ms`) from actual queue exposure (`entered_queue`,
  `queue_wait_ms`), pre-dispatch denial, and its rejection reason. Missing
  queue-entry evidence in historical records remains unknown.
- Foreground admission priority is an authorization decision: an explicit
  foreground intent is honored only for an authenticated, allowlisted client;
  otherwise only trusted Muse identity on a generation endpoint qualifies.
  Model/provider names must not grant or suppress priority.
- A retry is another physical attempt under the same logical request. Do not
  replay after visible output or when upstream execution is uncertain; retry
  only when evidence proves non-execution and the request deadline permits it.
- Transport errno classification is phase-aware: DNS and positively observed
  connect/TLS setup failures may prove `NOT_SENT`; failures during request
  write, response headers, body reads, or with unknown phase are `UNKNOWN`.
- The input-token guard runs after caller authorization and executable target
  binding but before admission or provider dispatch. It uses a conservative
  serialized-body estimate, records its basis and effective limit, and never
  truncates request content. Observe mode does not change delivery.
- Routing context checks include the reserved output-token limit when the
  request declares one. Unknown model context capacity remains explicitly
  marked unknown in the routing decision.
- Provider status, process exit, or a syntactically valid body alone does not
  establish a complete inference result. Preserve adapter-specific terminal
  semantics and classify interrupted streams as incomplete/uncertain.
- OpenCode Zen and Go are separate provider/account identities. Their current
  Console profile selects native Chat Completions, Embeddings, Responses,
  OpenAI Decisions, System One, Messages, Gemini, or models endpoints from the
  inbound intent, preserves that
  protocol's body and stream semantics, and emits only a validated
  caller/account-scoped session digest. Go text-generation requires the
  session header; embeddings, System One, and OpenAI Decisions do not. Legacy Zen omits
  embeddings, Gemini, and both decision protocols from its declared capability
  inventory.
  `gateway/providers/opencode.py` owns endpoint construction and stream
  protocol dispatch; `opencode_usage.py` owns shared typed token, cache, and
  billing normalization for buffered and streamed responses. Console requests
  identify Locus with its own User-Agent unless the caller supplied one.
  `providers/opencode_catalog.py` owns the fixed Go/Zen catalog URLs and the
  bounded allowlist projection used by the operator-triggered model inventory
  endpoint. It projects protocol identifiers only (never catalog URLs or SDK
  objects), and registration is allowed only for chat or embedding models with
  a protocol supported by the adapter; the runtime rechecks that eligibility.
  The runtime endpoint requires the gateway status key and an exact active
  managed provider/account; the dashboard also requires its session. Catalog
  access confirms list permission only, never per-model entitlement.
  A Go entitlement denial must not switch to Zen or another paid account.
  OpenCode's reported charge, list price, billing source, estimate marker, and
  Go allowance are separate typed accounting fields; never infer zero Go
  allowance from a zero cash charge, and never persist the raw usage block.
  Stream usage may arrive as partial protocol events: accumulate later
  reported fields with earlier reported fields, and do not let an absent or
  estimated field erase reported evidence.
- For local forensic correlation, request records may include a loopback
  peer address and ephemeral port so OS connection traces can join a socket
  to a logical request. These transport fields do not authenticate a caller
  or establish process identity; non-loopback peer addresses are omitted.
- Inference telemetry keeps inbound caller authentication separate from the
  outbound provider credential selected for an attempt. Never use the inbound
  `credential_id` as evidence of provider account binding. Outbound evidence
  may include an opaque credential identity/version reference and a one-way
  fingerprint of the selected key; it must never include the secret itself.
  Requested/resolved model identity is distinct from provider-reported served
  identity, which remains unknown when the upstream does not report it.
- Managed credential selection is exact on provider and account. One secret
  value may not be reused across configured environment-key and managed
  provider/account identities unless that exact pair is explicitly allowed by
  `LOCUS_SHARED_CREDENTIAL_POLICY`; enforce this during generation validation
  and every runtime managed-key registration, staging, and promotion.
  Persisted active, latest staged, or in-flight values remain in scope; drained
  retired history does not. Same-identity key versions remain valid during
  rotation.
- Rotation recovery reuses an exact latest inactive candidate after a
  pre-promotion restart. A durable `promotion_pending`, `draining`, or
  `deferred` operation may resume after an explicit retry of the exact active
  value; a `revoking` provider call must never replay. Never replay an
  interrupted provider revocation without explicit provider-side idempotency
  evidence. Persist a secret-free revocation operation before the provider
  call; expose a live call as `revoking`, and convert an interrupted call to
  `reconciliation_required` on manager startup. Require operator reconciliation
  instead of inferring or replaying the result.
- SSE event framing is preserved across reads. Precommit can withhold bytes,
  but its deadline and evidence policy must not expose reasoning as answer
  output or turn a missing terminal into success.
- Reported usage, estimated usage, actual cost, and estimated cost remain
  distinguishable. Enforced spend requires a real price, bounded output
  exposure, durable accounting, and the supported single-process authority.
  Non-billable metadata requests (`GET /v1/models` without body) are explicitly
  classified via the endpoint-intent system, bypassing monetary spend preflight
  without creating fictitious liabilities or unresolved dispatch records, while
  preserving standard authorization, admission, transport, and operational
  telemetry. Arbitrary GET requests, malformed requests, and inference requests
  remain subject to model resolution and spending enforcement.
- Admission token weight, predicted input usage, and provider-reported actual
  input usage are distinct. Conservative admission weight remains the basis
  for capacity and uncertain-liability protection; it is not a substitute for
  the calibrated estimate used to predict spend.
- Adaptive model capacity has one decision authority: the Python planner. In
  `shadow` mode, no adaptive component mutates the learned model target. Under
  Go-authoritative serving, the authority-specific capacity mutator first
  publishes the planner's target limit through the operator policy CAS and
  verifies the installed fingerprint; only then does the Python planner record
  the candidate locally. Missing, stale, rejected, or uncertain publication
  leaves the candidate unapplied and never falls back to Python-only enforcement.
  Publication selects that mutator from the serving generation's pinned
  `capacity_mode`; process environment is consulted only for legacy generation
  fixtures without a pinned mode.
  In `enforce` mode the
  Phase 2 planner is the sole target mutator and routine reductions require a
  comparable concurrency/throughput measurement; error rate or interactive TTFT
  alone cannot lower the target. Circuit breakers, provider retry deadlines,
  route pauses, and shared hard budgets remain independent dispatch gates and
  do not rewrite the learned target. Recovery exploration is bounded by fresh
  evidence, hysteresis, and cooldown/circuit state. Status reports mutation
  authority, time at the minimum, per-model queue depth/pressure, successful
  output-token throughput over the last 60 seconds, accepted demand,
  completion rate, timeout causes, configured provider ceiling, effective
  provider/gateway capacity, and the planner's experiment state. Candidate
  changes are evaluated on fresh post-change evidence; incomparable or
  incomplete experiments restore the previous approved target. Raw successes
  without reported output tokens cannot supply throughput evidence. A
  target-specific override requires unique ownership of its canonical model
  admission scope; removed targets lose their overrides during registry
  reconciliation. Operator capacity controls are generation-scoped and policy
  state is transferred at publication only for targets that remain valid.
- The capacity inspector is a READ-ONLY projection, and every fact it reports
  has one owner. `gateway/capacity_inspector.py` owns no limit and decides
  nothing: the admission controller publishes its own capacity facts through
  its public `capacity_inspection()` contract, and the inspector reads the
  authority's OWN capacity view for the caps the sidecar enforces. The report
  names four limit classes per provider target -- CONFIGURED (what the
  deployment declared), QUALIFIED (what the authority accepted), LEARNED (what
  measurement derived), and EFFECTIVE (what is in force now) -- together with
  the adjustment reason and the recovery state. Under Go-authoritative serving
  the qualified and effective columns come from the authority's view, never
  from the Python controller's opinion; an authority that did not report is
  reported as unavailable, never as "no limits". A candidate under evaluation
  is not qualified: the previously approved limit is. The inspector is reached
  through the operator control plane (`capacity_inspect`) and the CLI
  (`locus capacity inspect`); it mutates nothing, so it carries no generation
  pin.
- The capacity REPORT is assembled by one owner: `runtime/capacity_report.py`
  reads the admission controllers under the runtime's publication lock and the
  authority's capacity view through the runtime's own client, then hands the
  result to the inspector's projection. The operator control plane
  (`capacity_inspect`), the gateway's `/__locus_gateway_capacity` endpoint and
  the dashboard's `/api/capacity` proxy all read that owner, so the surfaces
  cannot report different limits from different reads. The endpoint is behind
  the status credential like every other diagnostic endpoint, and the report
  stays a projection: it publishes no policy and mutates no limit. In a
  serving application, the report snapshots controllers, authority client,
  and capacity mode from the installed runtime generation together; handler
  mirrors and the process environment are fallbacks only for legacy fixtures.
- Operator status reports capacity authority mode from the installed
  `RuntimeGeneration.capacity_mode`; it must not reread the process
  environment after that generation is serving.
- Shadow mode executes admission in Python and mirrors the actual initial and
  retry decision to Go with the pinned `CapacityRequest.identity_fields()`.
  The initial verdict and local capacity snapshot are captured atomically at
  the controller decision boundary; retry identity and deadline use the same
  effective queue budget as Python admission. Preview IPC runs only after the
  Python admission call returns, never under the controller lock, and never
  changes the Python verdict. Shared-authority
  previews are state-incomparable unless the qualification owner has proven
  equivalent occupancy; they must not be counted as parity matches. The
  concurrency mirror validates each preview verdict, authority epoch and
  policy revision. It reports valid preview responses separately from
  comparable/matched decisions. Process-bound counter snapshots delimit a
  qualification window; diagnostic-ring eviction is not a lost observation
  and cannot invalidate that window. Authenticated operator status projects
  separate preview-integration and decision-parity readiness from sanitized
  counters and identity evidence; process-lifetime tallies alone cannot
  qualify either windowed result. The authenticated `status` command accepts
  a prior mirror counter snapshot as `shadow_qualification_baseline`; the CLI
  captures and reuses it through `locus status --capture-shadow-baseline` and
  `locus status --shadow-baseline` without mutating admission policy.
- Provider-declared rate limits use the pinned executable identity: model scope
  applies across endpoints and environments for the same provider/account/model;
  account scope applies to the same provider/account. Unknown scope uses a
  known provider/account; an unverified identity uses a controller-wide gate.
  If a bounded scoped table is exhausted, retain live deadlines and use a
  controller-wide gate until the overflow deadline expires; status identifies
  the exhausted table. Success evidence cannot clear an
  unexpired provider retry deadline, and admission, retry readback, recovery
  probes, and status use the same scoped throttle records.
- Background concurrency caps and foreground headroom reservations are enforced
  hierarchically through the shared admission budget, protecting interactive
  responsiveness while priority aging prevents permanent background starvation.
  A shared-capacity release wakes EVERY registered peer controller (the
  releasing controller last); peer wake order rotates deterministically over
  the registry (identity-ordered, not WeakSet order), because wake order
  decides who wins the race for the freed slot, and a garbage-collected
  registration never breaks the wake nor accumulates in the registry.
- `gateway/physical_capacity_policy.py` is the single compiler for physical
  concurrency caps. Python shared admission and Go policy publication consume
  its effective provider fairness, client quota, exact provider/account
  concurrency limits, and background limits. Operator account ceilings use
  `LOCUS_ACCOUNT_CAPACITY_LIMITS` or TOML `[[account_capacity_limits]]` and
  are scoped by both provider and account; absence is unconfigured, not proof
  of an upstream entitlement. Go applies foreground reserve only to gateway
  capacity. Background
  work denied by that global reserve stays in the bounded queue and may promote
  once foreground activity frees headroom, matching Python admission. Do not
  derive a second policy image in either publisher.
- A configured `max_input_tokens_per_day` limit uses authenticated identity,
  durable accounting, atomic per-client holds, and a UTC calendar-day window.
  Count each physical attempt using the larger request estimate or recorded
  input usage, assigned to the UTC day it dispatched; retain the estimate for
  uncertain dispatches. Unknown same-day usage fails closed. Do not count a
  live dispatch twice as both a hold and a persisted liability.
- Operational views are observational. Dashboard mutations require a local
  operator session, same-origin requests, and the gateway's status credential;
  route changes, credential rotation, and config reload delegate to their
  existing owners. Never expose provider or client credential values in
  dashboard responses. Unverified configured routes must remain visibly
  unverified.
- The status payload carries the spend posture as an `accounting` projection
  built by `runtime/operator_status.py` from the serving generation: the
  accounting service's OWN effective
  modes and price version, plus the liabilities its guard still retains.
  An operator surface reads that owner; it never re-derives the books from
  a private list, and a deployment with no accounting service says so
  rather than reporting zero cost. Ledger health is also projected from the
  ledger owner: memory-backed storage is `NOT_CONFIGURED`; SQLite reports a
  bounded WAL, full-sync, and readability probe, not a scan of ledger contents
  or proof against storage hardware failure.
- The dashboard's `/api/live` and `/api/events` use the same authenticated,
  bounded live snapshot publisher. SSE subscribers share one poller and one
  latest-value buffer; reconnects use sequence IDs, and snapshot polling is
  the fallback. Current admission/capacity values come from gateway status;
  settled usage and outcomes come from the incremental telemetry index. Keep
  reported, estimated, and unavailable usage/cost distinct, and never count
  settled history as active gateway work. `telemetry_current` requires the
  index to be available, caught up (no live backlog or lost rotated
  sources), and explicitly verified against its tracked sources, and is
  blocked by an explicit gateway log-source mismatch. Fully consumed
  historical rotated/missing sources (indexed offset at or beyond the
  last recorded size) are retained as informational warnings only and do
  not invalidate verified current-source telemetry; missing sources with
  unindexed bytes and unread/unverifiable sources remain failures. An
  unknown gateway log source (older gateway, or a disconnected gateway)
  does not by itself make readable local telemetry unavailable; gateway
  connectivity and telemetry freshness remain separate signals. SSE
  event freshness and HTTP fallback snapshot freshness are tracked
  separately: a successful fallback poll must never report a stalled
  stream as connected. User-initiated policy Add/Remove edits mark the
  policy form dirty so polling preserves them; server-driven rendering
  does not mark dirty.
- Managed provider-key installation and rotation arrive through the local
  credential recipient socket. In the hardened security profile, rotation
  requires a provider validation result unless
  `LOCUS_ALLOW_UNVERIFIED_CREDENTIAL_ROTATION=1` is explicitly configured.
  Compatibility mode retains the honest unverified rotation outcome. Provider
  validation has a bounded wait; timeout or validation-worker exhaustion leaves
  the staged version inactive and the prior version active. A synchronous
  adapter call that times out may continue in a daemon worker, so concurrent
  orphaned validators are process-bounded.
- The authenticated status API and readiness endpoint share the versioned
  operational-health snapshot. Per-route evidence must identify its source,
  observation time, verification state, and reason; request outcomes are not
  independent availability probes.
- Operator CLI socket discovery preserves explicit overrides, then selects a
  control socket that accepts a connection before falling back to the path for
  a future process. When it selects a legacy socket, its status key must come
  from that same state directory. Keep control authentication enabled.
- Successful control receipts include the serving process PID and deployment
  identity. State-changing CLI commands pin authenticated readback to that
  Unix peer PID and compare deployment identity before claiming success; an
  unknown or replaced process leaves the result ambiguous and is never replayed.
- When recovery supplies an expected PID, verify the Unix socket peer PID
  before sending any authenticated control command; fail closed where the
  platform cannot provide peer credentials.
- The installed operator CLI dispatches recognized commands explicitly;
  empty invocation and option-prefixed legacy gateway arguments retain the
  foreground startup path, while an unknown positional command is an error
  and must never start a gateway as a fallback.
- Deployment recovery records are audit inputs, not a second admission or
  process-identity authority. Resume a prior process only when the recorded
  PID, executable, startup receipt, exact route set, drained idle state, and
  non-shutdown state all match fresh systemd and authenticated-control
  observations. Missing or contradictory evidence blocks recovery.
  Activation is an explicit transaction with forward-only stages
  (`candidate_started -> paused_verified -> activation_authorized ->
  serving_verified -> complete`) recording the expected release id, PID,
  route set, and runtime generation; `serving_verified` requires fresh live
  evidence that global admission is OPEN, and `complete` is refused while
  global admission remains paused. An interrupted activation records a
  persistent recovery action and is attributed by the readiness probe as
  `deployment_activation_pending`, separately from provider failure and
  source drift.
- A typed deployment transaction may enter terminal `SUPERSEDED` only through
  `reconcile_superseded_transaction()` from `RECOVERY_REQUIRED`. It pins the
  original hash and revision under the existing journal lock, archives the
  exact original bytes before the transition, and requires operator approval,
  fresh serving process/release and configuration evidence, confirmed absence
  of candidate overrides, and independently recoverable rollback material.
  `create_transaction()` accepts that terminal state only after verifying the
  original archive. A PID or release mismatch alone never qualifies; ambiguous
  evidence remains blocked. Compatibility-format recovery records remain
  owned by `ops/deployment_recovery.py`. That compatibility controller may
  terminally disposition only a `candidate_override_written` record whose
  candidate has not started or been authorized, and only with a hash-pinned
  current serving identity, matching route inventory, confirmed absence of
  candidate overrides, independent rollback material, and explicit operator
  authorization. The journal module supplies the shared locks, original-byte
  archive, and atomic compare-and-swap write; a superseded legacy record cannot
  resume, advance checkpoints, or overwrite its archived disposition.
- Readiness includes admission state from the admission controllers. A drain,
  shutdown, or unavailable admission snapshot makes serving readiness false;
  liveness remains independent of admission and provider health. Provider
  readiness is OPT-IN: when the operational views are not configured, provider
  health is unobservable rather than failed, so readiness reports
  not-configured/unknown and stays serving ONLY while every genuine gate
  (admission ready, publication complete, credential health not blocking) is
  clean. A genuine serving withdrawal -- drain, shutdown, incomplete
  publication, a credential-health block, or a configured-but-unusable core
  provider -- keeps readiness false regardless of whether the views are on.
  `observability.health` owns provider/admission, credential, and Go-authority
  input projections; `runtime/serving_readiness.py` gathers those owned facts
  and composes them with publication state into the final readiness
  payload/status decision. The handler selects the serving services/runtime
  and retains HTTP framing. The bounded server's 2 ms request-line peek uses
  `selectors.DefaultSelector`, followed by a non-consuming socket peek, so
  liveness/status classification remains valid for high-numbered descriptors.
- `LOCUS_START_PAUSED=1` seeds the existing process-wide admission drain
  before controllers and the listener are created. Requests stay rejected and
  readiness stays false until the authenticated operator resume control clears
  that same admission authority; do not add a second startup drain state.
  That one drain authority carries bounded, content-free provenance --
  `origin`, `reason_code`, `since`, `operator_action_id`,
  `deployment_release_id` -- distinguishing startup, operator,
  rollback-protection, and authority-failure pauses, and exposes it through
  the authenticated status and `locus status`; telemetry failure never
  disables admission protection.
- HTTP ingress and provider execution are separate bounded pools. A request
  releases its ingress slot as soon as it enters a provider's admission queue,
  so that queue does not hold request parsing capacity while it waits.
  Admission granted takes an execution slot; a retry release returns to
  ingress before retry admission. The accept loop never waits on ingress:
  ordinary handlers and control handlers have separate bounded pools, and
  each provider's parked admission handlers have a quota that leaves headroom
  for other providers. Excess connections receive a best-effort nonblocking
  HTTP 503. Only complete, valid health/status request lines use the reserved
  control pool; authorization remains in the handler. The aggregate request
  header deadline bounds slow or incomplete headers. Accept-to-handler timing
  excludes time in the kernel listen backlog and is not client latency. The
  operator counters include ingress, execution, admission waiters, control
  handlers, overload rejections, and admitted in-flight streams.
- Optional provider metadata probes use only the bound adapter's body-free
  `GET models` request, are disabled unless explicitly configured, and report
  API reachability separately from request reliability and inference
  readiness. Mark probe evidence stale after two configured intervals. They
  must not update request-outcome health or send inference.
- The dashboard keeps the raw final request outcome and assigns one
  attribution category per logical request. Provider failures, client
  disconnects, uncertain execution, precommit failures, delivery failures,
  admission denials, verified success, and unknown outcomes remain distinct.
- Batch jobs are owned by `gateway/batch/` for durable job state, caller
  ownership, idempotent submission, cancellation, and result projection;
  within it `batch/access_policy.py` owns submission/store access policy,
  `BatchSubmissionService.get_authorized_job` composes a durable read with
  that policy,
  `batch/provider_capacity.py` owns provider capacity resolution for batch
  work, and `batch/managed_runner.py` owns gateway-managed execution.
  Gateway-managed batch execution must reuse the existing request
  authorization, target binding, capacity authority, provider dispatch, and
  accounting owners; it must not create a second provider-routing or retry
  policy. `batch/gateway_dispatch.py` binds the pinned generation's
  environment controller, runtime Go authority, policy revision, and
  execution-context resolver to `batch/dispatch.py`; the HTTP mixin adapts
  its request context and retains only the legacy test seam. Each managed item
  acquires and settles its permit through the
  serving generation's authority (Go in authoritative-Go mode, existing
  controller in Python/shadow mode) and renews Go leases while inference is
  executing. Startup and reload pass the serving handler to batch runtime
  initialization and refresh; the batch mixin must not import the entrypoint
  to discover it. Dashboard job controls remain status-credential gated and
  observational except for explicit cancellation.
- The capacity wire has ONE owner (`runtime/go_capacity_transport.py`) and
  TWO roles on top of it. The worker role owns admission; the operator role
  owns the authority's own mutations. Neither role inherits the other: the
  operator client holds no admission handle and exposes no admission
  operation, so it can never mint or settle server-side capacity, and the
  worker client exposes no drain, policy publication or recovery reconcile.
  The roles share the wire, not the protocol.
- An unresolved Go liability is durable AND owned. The retained records have
  ONE owner (`runtime/go_liability_state.py`), and the durable journal
  restores a record through the CLIENT'S PUBLIC CONTRACT and finds the
  owning client through the REGISTRY'S PUBLIC LOOKUP -- a module never
  reaches into another module's private attributes, and the plane's modules
  do not import each other in a cycle. The shutdown handoff
  acknowledges a liability by its IMMUTABLE identity (authority
  instance, epoch, reservation id or queue token, operation id,
  request fingerprint) -- never by a dictionary key or an object
  reference -- and removes the local entry only when the identity still
  matches, so a concurrent replacement survives. The startup consumer
  of the durable liability journal RESTORES a retained liability into
  live ownership, bound to its original authority and worker identity;
  a record that only stays in the journal has no owner and cannot be
  reconciled. A liability is discharged only when its exact server-side
  unit is provably gone; an ambiguous observation retains it.
  The durable journal ACKNOWLEDGES only what it has provably written:
  the whole batch is serialized and validated before the journal is
  opened, an unserializable record fails the batch, an empty batch
  acknowledges nothing, and a failed file OR parent-directory fsync
  fails the acknowledgment. The acknowledgment is the permission to
  forget a liability, so it is never granted on a partial or unproven
  write.
  A recovered liability has exactly three outcomes: DISCHARGED (its
  server-side unit is provably gone), RESTORED (it was re-inserted into
  a live owner, bound to its original authority identity), or
  DURABLE-ONLY (it is still in the journal but NO owner received it).
  A durable-only liability blocks readiness until an authorized
  recovery path accounts for it: it must never be reported as a
  successful ownership transfer.
  A shared sidecar domain is evicted only when it owns NOTHING -- no
  live reservations, no pending acquisitions, no unresolved
  liabilities. Evicting a domain that still owns a liability would
  remove it from the registry that owns the handoff and recovery path.
  A journaled liability is observed ONLY through the authority that
  OWNS it: the client registered for the record's exact socket domain.
  Another authority answers NOT_FOUND for a reservation it never
  issued, and that answer is never evidence of settlement. A record
  whose owning domain cannot be resolved, or whose observer is behind
  the record's authority epoch, is preserved as DURABLE-ONLY and
  blocks readiness -- it is never discharged.
  A recovery pass is bounded in RECORDS SCANNED, not only in distinct
  record ids: a journal of duplicates is still an unbounded scan. A
  truncated pass, a corrupt record, or an unreadable record blocks
  readiness until an authorized recovery path accounts for it, and the
  pass leaves a durable checkpoint so a later pass resumes. The
  checkpoint names the START of the record the pass did NOT process, so
  the passes between them cover the journal EXACTLY once: a checkpoint
  taken after an unread record was consumed skips that record
  permanently, and a bounded pass that drops one record per pass can
  never reconcile the journal. A terminal observation discharges a
  recorded liability only when the observer's authority identity was
  POSITIVELY verified; a missing instance or epoch is UNKNOWN, never
  matching evidence, so an unattributable observer preserves the
  liability instead of discharging it. The journal is compacted only
  after a COMPLETE pass, and only records whose terminal disposition is
  durably proven are removed; a restored, unowned, corrupt, or
  unexamined record is KEPT, because the journal is its only durable
  copy. The append writer and the compactor are serialized by ONE
  cross-process lock, and a compaction carries over any append that
  lands in its read/rewrite window, so a committed append is never
  erased by a compaction that started before it. That lock FAILS
  CLOSED: when it cannot be created, opened, or acquired, the append
  does NOT acknowledge and the compaction does NOT rename, because an
  operation that proceeds without its exclusion is exactly the
  durable-liability loss the lock exists to prevent.
- `LOCUS_CAPACITY_MODE` is validated with the candidate config and copied into
  the installed `RuntimeGeneration`; request admission and handler parking read
  that generation binding rather than the mutable process environment. A
  generation with an invalid or ambiguous mode is never published.
- A native batch submission is admitted by the SERVING physical authority. The
  production executor factory resolves that mode from the installed generation's
  own immutable `capacity_mode` binding and passes it explicitly; it is never
  inferred from a job's optional attributes, and a Python-only headroom guard
  is never built while the gateway serves with the Go authority. A MISMATCH
  between the installed generation's pinned mode and the current configuration
  is refused: the physical authority is ambiguous, and an ambiguous authority
  is never guessed. The submission's permit carries the COMPLETE
  executable scope (provider, account, environment, executable model, target,
  credential-capacity scope), resolved once and carried on the durable record,
  because the Go authority enforces scoped ceilings. A job with several
  executable models is refused explicitly: one model-scoped permit cannot
  represent independent per-model ceilings. A queue cancellation reports a
  typed outcome (withdrawn, already-terminal, promotion-won, unreconciled) and
  never claims a withdrawal it cannot prove.
- The Go sidecar's operator-role operations (policy installation, drain,
  reconcile) are served on a SEPARATE OPERATOR SOCKET when one is configured,
  and the worker socket REFUSES them. This is what lets the deployment give
  the gateway a WORKER identity while the operator control plane holds the
  OPERATOR identity. The operator socket serves ONLY the operator
  operations and refuses worker operations. Group membership grants
  REACHABILITY only -- the numeric peer authorization decides what a peer may
  DO, so the worker and operator roles stay separate.
- The two roles are also separate CLIENTS: the worker client exposes no
  drain, no policy installation and no recovery reconcile, so no code path
  can reach an operator operation by accident. The client is INJECTED --
  the composition creates it and the runtime carries it -- so the request
  path, the control plane and the readiness readers receive the client
  they must use instead of looking one up in a process-global registry.
- The capacity wire's VOCABULARIES have ONE owner: the release outcomes
  and the "already settled" rejections are declared in
  `gateway/runtime/go_protocol.py`, which the manifest asserts and
  `verify/check_protocol_conformance.py` enforces. The admission seam,
  the coordinator's go-mode holder and the batch headroom guard consume
  that vocabulary; none of them describes it again, because a second
  description is a second contract and the same release would then be
  accepted by one authority and refused by another. The batch package
  reads the shared vocabulary through the authority INTERFACE, never the
  wire module.
- A failed shared-admission release must leave the hierarchy UNCHANGED:
  the gateway-wide slot is not freed by a release that failed, and a
  rollback that cannot be applied is counted as an accounting anomaly
  rather than passing silently.
- Reaching the operator socket's PATH does not change the caller's identity:
  the socket authorizes the peer's NUMERIC UID, so a serving gateway running
  as the WORKER account is refused even when it connects to the operator
  socket. The policy publication is therefore BROKERED: a separate operator
  process (the operator broker) holds the operator identity, and the serving
  gateway submits only a CONSTRAINED, auditable publication request. The
  broker never relays an arbitrary operation and never accepts a socket path,
  a credential, or prompt/response content from its peer. A publication that
  cannot be brokered is REFUSED, never published directly by a worker
  identity. The broker's OWN socket is reached by the serving gateway
  under a DIFFERENT service identity, so it is created 0660 with the
  deployment's access GROUP: an owner-only socket would be unreachable
  by the very peer the broker exists to serve. Applying that access
  policy is FATAL on failure -- a chmod or chown that fails stops the
  broker from starting rather than leaving an unreachable socket behind
  a healthy-looking process. The group carries REACHABILITY only; the
  broker's operation allow-list and the sidecar's numeric peer
  authorization still decide what a peer may DO.
  Broker resolution distinguishes an explicitly unset single-identity
  configuration from a ready, unavailable, misconfigured, or unauthorized
  broker. Direct operator access is allowed only when both the broker socket
  and separate operator socket are unset; a configured separate operator
  socket requires the broker. Configured broker intent that cannot be verified
  fails closed. Readiness requires a successful broker authority snapshot with
  a concrete authority instance and epoch, not just a socket path.
  The broker's startup NEVER DESTROYS an unrelated file: a path that
  exists but is NOT a socket is refused, and only a socket whose
  connect is REFUSED is replaced. The connect error is PRESERVED, so
  an ambiguous observation -- a permission error, a timeout, any
  failure without a positive answer -- refuses the replacement: a
  socket the broker may not connect to may be serving a peer that
  IS allowed to connect, and unlinking it would take down a live
  endpoint the broker never proved was dead. The probe and the
  unlink are two operations, so the recorded identity is RE-VERIFIED
  immediately before the cleanup and a changed path is an error;
  cooperating brokers SERIALIZE their startup with an exclusive lock
  derived from the socket path. That lock is MANDATORY, not
  best-effort: an unavailable lock -- no `fcntl`, a lock file that
  cannot be opened, or a bounded-wait acquisition timeout -- REFUSES
  the startup with a dedicated error BEFORE the socket is bound or
  the path is touched, because an unguarded bind is what let two
  cooperating brokers enter their startup paths at once. The recheck
  narrows the window, and the dedicated runtime directory's ownership
  is the rest of the safety argument. The broker also states its PEER AUTHORIZATION
  explicitly: the permitted UIDs come from the kernel's
  `SO_PEERCRED`, and an unidentified peer is never authorized. That
  is peer authorization -- WHO may ask -- and it is SEPARATE from
  application authorization: a permitted peer can still submit any
  request in the allow-list, so the authenticated operator-control
  path remains the application-level boundary. Neither substitutes
  for the other. The broker's concurrent handlers are BOUNDED, and a
  finished handler is removed from the tracking set, so the broker
  never admits unbounded concurrent work and never accumulates a
  record of every request it ever served. A request is VALIDATED, not
  coerced: the protocol version must be exactly the supported one, and
  the drain flag must be a JSON boolean -- the string "false" is not
  false, and a missing or null value is not false either. The service
  units run out of a SHARED RELEASE LOCATION, never a private user's
  home directory, because a service account that cannot traverse the
  home directory cannot reach its own code; each service manages its
  OWN runtime directory, because systemd recursively chowns a runtime
  directory to its unit's user and two units managing one directory
  would fight over its ownership; and the active release is a
  content-addressed, verified release swapped in atomically, never
  modified in place. The sidecar binary is part of every release: it
  is built from the source tree or supplied and verified, its digest
  is part of the release identity, and a release without it is never
  activated. The binary link is PERMANENT and resolves through the
  active release, so the executable and the code it serves cannot
  drift apart, and the release identity is the STAGED BUNDLE's digest
  -- so it covers the actual executable bytes, not merely the source
  that produced them. A legacy fixed-binary installation is a
  DISTINCT migration case: the old executable is captured and
  preserved, the new release is activated before the link is
  installed, so an interruption never leaves a dangling link.
- A recovery ownership transfer is TWO PHASE across separate identities: the
  recovering WORKER claims (proving its identity by its own connection, never
  by a PID in a request body), and the OPERATOR authorizes the transfer by
  naming that claim. Only the reservations the worker claimed may be
  transferred, an out-of-claim reservation id is refused BEFORE the engine
  reconciles, and the reported transfer count is the number of identities
  ACTUALLY rebound. A failed or partial transfer never lowers the recovery
  gate. Ownership is bound to a PROCESS INCARNATION, not a PID alone, so a
  later process that reuses the PID cannot inherit a reservation.
- The Go lease supervisor's in-flight guard means "no renewal is in flight".
  A terminal settlement waits for an in-flight renewal to finish, and a
  renewal that outlives the bounded wait leaves the lease's health UNKNOWN on
  the HOLDER. A clean settlement never sleeps out the wait.
- Durable batch lifecycle: PENDING --CAS claim--> SUBMITTING --upstream id-->
  QUEUED --poll--> RUNNING --> COMPLETED/FAILED/CANCELLED; SUBMITTING with no
  upstream id and no recorded retryable provider answer (crash window), or
  RUNNING interrupted, becomes UNCERTAIN and is never resubmitted; a
  provider-explicit 429/5xx on submit stays SUBMITTING and claimable within
  a retry budget. QUEUED native with an upstream id stays QUEUED for polling
  and is never locally cancelled (cancellation sets a flag only until the
  provider reaches a terminal status; authenticated routes issue native
  Anthropic/OpenAI provider cancel calls and keep ambiguous work under polling
  and reconciliation; OpenRouter remains poll-only). Native executors
  (OpenRouter, Anthropic, OpenAI) are
  default-off: capability + operator allowlist + generation-installed
  executor authority are all required. See `gateway/batch/README.md`.
- Required generation-publication effects run after the manager/runtime swap
  and before dispatch readiness is restored. This includes Go capacity
  policy, admission-controller generation fencing and capacity authority
  installation, credential identity activation, health activation, route-set
  synchronization, and batch provider-capacity publication. The prior
  controller map comes from the previous `RuntimeGeneration`, never a handler
  mirror. If any required effect fails, retain the installed generation but
  block new dispatch and report readiness as 503 until a later complete
  publication repairs the effects. `publish_runtime_to_handler()` is only a
  compatibility projection and must not mutate authority state. This is not
  an atomic rollback; preserve the explicit publication failure state.
- Request timing fields are stage markers, not additive latency buckets.
  `proxy_entry_to_admission_ms` ends immediately before admission acquisition;
  `admission_wait_ms` is measured by admission; and
  `admission_return_to_first_attempt_start_ms` ends after the provider request
  is built, immediately before `adapter.send`. That last boundary is not the
  first network write. Per-attempt transport timings separately record
  connection setup, request write, and response-header wait. First-byte and
  first answer/tool timestamps are relative to attempt start. Downstream
  commit currently means HTTP response headers committed; do not describe it
  as first answer body delivery. Output-to-commit is absent when headers were
  committed before semantic output; do not convert that ordering into a zero
  delay. Preserve the strict precommit gate.
- Provider readiness is opt-in through `LOCUS_OPERATIONAL_VIEWS`; deprecated
  `FI_GW_*` and `FI_GATEWAY_*` aliases remain supported by the canonical-first
  environment resolver.

## Change and verification path

Trace the request from `runtime/coordinator.py` through the owning stage;
avoid duplicating policy in a caller. Use the risk group before editing:

- Admission: `python3 ops/test_impact.py admission --check`
- Dispatch/retry/settlement: `python3 ops/test_impact.py coordinator --check`
- Stream/precommit: `http_delivery` and `precommit`
- Runtime publication/reload: `publication`
- Telemetry projection: `dashboard_telemetry`

Run the listed group after focused tests. For an externally visible guarantee,
add or run an integration test through the real gateway request path. A unit
test, mock provider, or synthetic benchmark proves only that boundary. Label
live-provider, staging, and production behavior unqualified unless it was
actually exercised.

## Child DOX Index

| Path | Purpose |
|------|---------|
| `router/` | Provider destination selection and fallback rules. |
| `security/` | Caller identity, authorization, and credential trust boundaries. |
