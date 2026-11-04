# Gateway engineering contract

## Ownership

The gateway owns one local request lifecycle: validate and authorize the
caller, bind one runtime generation and destination, acquire bounded
admission, dispatch and supervise provider attempts, deliver a correctly
terminated response, then settle accounting and evidence. It does not own
provider inference or invent a substitute model.

- `runtime/coordinator*.py`: request plan, attempt ownership, retry decisions,
  and settlement.
- `admission*.py`: bounded queueing, atomic reservations, capacity policy,
  and exactly-once release.
- `providers/` and `transport*.py`: provider request/response semantics,
  transport deadlines, and connection reuse.
- `runtime/http*.py` and `streaming*.py`: HTTP delivery, SSE semantics,
  precommit, cancellation, and terminal evidence.
- `accounting/` and `runtime/http_budget.py`: usage provenance, spend
  preflight, attempt recording, and uncertain-liability recovery.
- `observability/` owns runtime evidence. `dashboard*.py` owns the local
  operator UI and its session gate; evidence views are projections, while
  credential rotation, route toggles, and generation reloads must delegate to
  their existing credential, route-state, and runtime-publication owners.

## Binding invariants

- A request uses one pinned generation and one bound provider/account/model
  target. A rejected configuration candidate cannot alter the active one.
- Authorization and destination checks complete before upstream dispatch.
  Client control headers and locally managed credentials never flow upstream.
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
  pre-promotion restart and treats an already-active value as a no-op. Never
  replay an interrupted provider revocation without explicit provider-side
  idempotency evidence; its prior result remains unknown and requires
  reconciliation.
- SSE event framing is preserved across reads. Precommit can withhold bytes,
  but its deadline and evidence policy must not expose reasoning as answer
  output or turn a missing terminal into success.
- Reported usage, estimated usage, actual cost, and estimated cost remain
  distinguishable. Enforced spend requires a real price, bounded output
  exposure, durable accounting, and the supported single-process authority.
- Admission token weight, predicted input usage, and provider-reported actual
  input usage are distinct. Conservative admission weight remains the basis
  for capacity and uncertain-liability protection; it is not a substitute for
  the calibrated estimate used to predict spend.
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
- In the hardened security profile, managed credential rotation requires a
  provider validation result unless `LOCUS_ALLOW_UNVERIFIED_CREDENTIAL_ROTATION=1`
  is explicitly configured. Compatibility mode retains the honest unverified
  rotation outcome.
- The authenticated status API and readiness endpoint share the versioned
  operational-health snapshot. Per-route evidence must identify its source,
  observation time, verification state, and reason; request outcomes are not
  independent availability probes.
- Operator CLI socket discovery preserves explicit overrides, then selects a
  control socket that accepts a connection before falling back to the path for
  a future process. When it selects a legacy socket, its status key must come
  from that same state directory. Keep control authentication enabled.
- When recovery supplies an expected PID, verify the Unix socket peer PID
  before sending any authenticated control command; fail closed where the
  platform cannot provide peer credentials.
- Deployment recovery records are audit inputs, not a second admission or
  process-identity authority. Resume a prior process only when the recorded
  PID, executable, startup receipt, exact route set, drained idle state, and
  non-shutdown state all match fresh systemd and authenticated-control
  observations. Missing or contradictory evidence blocks recovery.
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
- `LOCUS_START_PAUSED=1` seeds the existing process-wide admission drain
  before controllers and the listener are created. Requests stay rejected and
  readiness stays false until the authenticated operator resume control clears
  that same admission authority; do not add a second startup drain state.
- HTTP ingress and provider execution are separate bounded pools. An admission
  WAIT holds an ingress slot but NOT an execution slot, so a request queued for
  one provider cannot starve an eligible request on another provider that has
  free capacity. Admission granted releases the ingress slot and takes an
  execution slot; a retry release reverses it. Both pools stay bounded, and
  the operator-visible counters (ingress active, execution active, workers
  waiting for admission, admitted in-flight streams, admission queue depth)
  stay truthful.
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
  ownership, idempotent submission, cancellation, and result projection.
  Gateway-managed batch execution must reuse the existing request authorization,
  target binding, admission, provider dispatch, and accounting owners; it must
  not create a second provider-routing or retry policy. Dashboard job controls
  remain status-credential gated and observational except for explicit
  cancellation.
- Required generation-publication effects run after the manager/runtime swap.
  If health activation or route-set synchronization fails, retain the
  installed generation but block new dispatch and report readiness as 503
  until a later complete publication repairs the effects. This is not an
  atomic rollback; preserve the explicit publication failure state.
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
