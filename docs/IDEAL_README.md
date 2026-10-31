# LOCUS

### The Local-First Intelligence Gateway

**One endpoint. Every model. Independent execution. Unified intelligence.**

Locus is a self-hosted, security-first inference gateway and orchestration system that connects applications, coding agents, autonomous workflows, and users to multiple AI providers through one reliable interface.

It provides unified API access, credential isolation, intelligent routing, parallel execution, streaming, adaptive resource scheduling, durable accounting, policy enforcement, and multi-model result synthesis.

Locus is designed to make inference infrastructure **predictable, observable, secure, and controllable** without sacrificing the capabilities of the underlying models or providers.

It is not another model provider. It is the infrastructure between clients and intelligence.

> **Product vision:** This README describes Locus in its idealized, fully implemented state. It is the target architecture and behavior, not an assertion of current release readiness.

---

## 1. Why Locus Exists

AI applications increasingly depend on multiple models, multiple providers, different API protocols, separate credentials, incompatible usage accounting, and inconsistent failure semantics.

A single application may need:

- A fast coding model for implementation.
- A reasoning model for difficult decisions.
- A separate model for independent verification.
- Several providers for availability and price optimization.
- Local inference for privacy, offline operation, or reduced cost.
- Consistent streaming behavior across all of them.

Existing approaches often force developers to integrate every provider individually or use a proxy that hides important operational behavior.

That introduces unnecessary complexity.

A request may appear slow because of local queueing rather than provider inference. One exhausted API credential may degrade unrelated traffic. A partial response may be reported as success. A retry may repeat a chargeable operation. A model comparison may mistake agreement for correctness.

Locus makes these boundaries explicit.

**The client describes what it needs. Locus determines how to execute it within the client's authorized policy.**

The result is a unified inference system with independent resource ownership, verifiable request lifecycles, and complete operational visibility.

---

## 2. Core Principles

Locus is built around a small set of non-negotiable principles.

**Local-first ownership.** The operator owns configuration, credentials, routing, logs, policies, and deployment. No Locus-operated cloud account is required.

**Independence by default.** Different providers, accounts, models, clients, and streams have independent execution and failure domains unless an explicit shared resource or policy connects them.

**Security before convenience.** Identity, authorization, destination validation, credential selection, and budget checks occur before upstream dispatch.

**One authoritative lifecycle.** Every request has one coordinator responsible for its execution state, attempts, retries, delivery, and final outcome.

**Explicit uncertainty.** Unknown execution, incomplete delivery, unreliable usage, and unverified results remain unknown. Locus never invents successful outcomes.

**Performance without hidden coupling.** A stalled provider cannot silently consume another provider's dedicated capacity. Shared resources are visible, bounded, and governed.

**Evidence over assumptions.** Routing decisions, failures, provider performance, expenditure, and synthesis results carry the evidence needed to explain them.

**Minimal operational friction.** The simplest deployment is one installation, one configuration, and one local endpoint. Advanced capabilities are opt-in and composable.

**Compatibility by contract.** API translations preserve meaning or reject unsupported behavior. They never silently discard required capabilities.

---

## 3. What Locus Provides

| Capability | Full-product behavior |
|---|---|
| Unified inference API | OpenAI-compatible, Anthropic-compatible, and native provider protocols through one gateway |
| Multi-provider connectivity | Cloud, enterprise, and local inference backends |
| Independent concurrency | Isolated provider, account, model, client, and stream capacity domains |
| Intelligent routing | Policy-driven selection by capability, latency, cost, health, context, and preference |
| Parallel inference | One request dispatched to multiple authorized targets concurrently |
| Multi-model synthesis | Compare, rank, verify, reconcile, and merge provider results |
| Credential management | Dedicated identities, leases, rotation, quarantine, health, and usage attribution |
| Streaming | Incremental, bounded, protocol-correct delivery with backpressure and cancellation |
| Reliability | Typed failures, circuit breakers, retry authorization, graceful degradation, and recovery |
| Accounting | Request-level token usage, estimated costs, budgets, reservations, and durable settlement |
| Operations | CLI, TUI, WebUI, runtime controls, diagnostics, and hot reload |
| Security | Zero-trust access policy, auditability, secret protection, and constrained outbound destinations |
| Automation | Workload profiles, batch execution, scheduling, and programmable policies |
| Deployment | Local service, standalone host, or explicitly configured distributed topology |

---

# 4. Quick Start

Locus is designed to be usable immediately after installation.

```bash
locus init
locus serve
```

The gateway starts on the local interface:

```text
LOCUS

Status           READY
Gateway          http://127.0.0.1:18769
Control          ~/.local/share/locus/control.sock
Configuration    ~/.config/locus/config.toml

Providers        5 configured
Models           18 available
Routes           12 active
Security         Enforced
Accounting       Active
Observability    Active
```

Clients connect to one API endpoint.

```bash
export OPENAI_BASE_URL=http://127.0.0.1:18769/v1
export OPENAI_API_KEY="$LOCUS_CLIENT_TOKEN"
```

A conventional request remains conventional:

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://127.0.0.1:18769/v1",
    api_key="LOCUS_CLIENT_TOKEN",
)

response = client.chat.completions.create(
    model="coding/default",
    messages=[
        {"role": "user", "content": "Review this function."}
    ],
)

print(response.choices[0].message.content)
```

Locus handles the authorized model resolution, credential binding, admission, transport, response translation, usage accounting, and cleanup.

The client does not need to know which credential or provider account was selected.

---

# 5. System Architecture

```text
                        CLIENTS
      ┌──────────────────────────────────────────┐
      │ Muse · Hermes · OpenCode · Codex         │
      │ CLI tools · Web applications · Agents     │
      │ SDKs · Services · Automation              │
      └─────────────────────┬────────────────────┘
                            │
                    UNIFIED API GATEWAY
                            │
      ┌─────────────────────▼────────────────────┐
      │           IDENTITY & SECURITY             │
      │ Authentication · Authorization · Scopes   │
      │ Client Policy · Destination Validation    │
      └─────────────────────┬────────────────────┘
                            │
      ┌─────────────────────▼────────────────────┐
      │              REQUEST PLANNER              │
      │ Capabilities · Model Resolution · Policy  │
      │ Execution Strategy · Budget Preflight     │
      └─────────────────────┬────────────────────┘
                            │
      ┌─────────────────────▼────────────────────┐
      │           EXECUTION COORDINATOR           │
      │ Lifecycle · Attempts · Retry Authority    │
      │ Reservation · Cancellation · Settlement   │
      └─────────────────────┬────────────────────┘
                            │
      ┌─────────────────────▼────────────────────┐
      │        ISOLATED ADMISSION DOMAINS         │
      │ Provider · Account · Model · Client       │
      │ Governor · Fair Queues · Circuit Breakers │
      └────┬────────┬────────┬────────┬───────────┘
           │        │        │        │
       ┌───▼──┐ ┌───▼──┐ ┌───▼──┐ ┌───▼──┐
       │ Meta │ │  FI  │ │  OR  │ │Local │  ...
       └───┬──┘ └───┬──┘ └───┬──┘ └───┬──┘
           │        │        │        │
       Independent upstream transports
           │        │        │        │
       ┌───▼────────▼────────▼────────▼───┐
       │      DELIVERY & EVIDENCE          │
       │ SSE · Backpressure · Terminal     │
       │ Classification · Usage Receipts   │
       └────────────────┬─────────────────┘
                        │
       ┌────────────────▼─────────────────┐
       │       OPTIONAL SYNTHESIS          │
       │ Comparison · Quorum · Adjudication│
       │ Weighted Fusion · Verification    │
       └────────────────┬─────────────────┘
                        │
                    CLIENT RESULT

Cross-cutting systems:
Credential Authority · Accounting Ledger
Policy Registry · Audit Log · Telemetry
Configuration Generation · Control Plane
```

The architecture separates **control plane**, **execution plane**, and **evidence plane**.

The control plane decides what is permitted and configured.

The execution plane performs authorized work.

The evidence plane records what actually occurred.

No layer may silently assume authority belonging to another.

---

# 6. Provider and Model Connectivity

Locus supports heterogeneous inference infrastructure through provider adapters.

### Provider categories

**Managed cloud providers**

Connect to hosted model APIs using their supported authentication, endpoint, rate-limit, and response protocols.

**Inference aggregators**

Connect to services that expose multiple models or upstream accounts through one provider API.

**Direct model providers**

Connect to individual model vendors with provider-specific capabilities and transport behavior.

**Local inference**

Connect to local engines such as llama.cpp or other compatible HTTP inference servers, subject to the model and endpoint capabilities they actually expose.

**Private enterprise endpoints**

Connect to explicitly authorized private or on-premises inference infrastructure.

### Provider adapters

Every adapter declares its capabilities.

These may include:

- Supported request and response protocols.
- Chat, completion, message, and response endpoints.
- Tool calling and structured outputs.
- Streaming and terminal-event semantics.
- Reasoning-output handling.
- Context and output limits.
- Usage-reporting provenance.
- Retry and idempotency support.
- Rate-limit signals and account quotas.
- Batch support, when offered by that provider.
- Pricing metadata and billing units.

An adapter cannot claim a feature merely because its API resembles another provider's API.

If a requested capability cannot be faithfully represented, Locus rejects the operation with a typed capability error or selects another authorized target.

### Model registry

Each executable model is represented by a qualified identity:

```text
provider / account / model / revision
```

For example:

```text
meta/account-main/model-a
freeinference/account-prod/model-b
openrouter/account-jev/model-c
local/workstation/model-d
```

User-facing aliases resolve to one or more of these qualified targets.

```text
coding/default
reasoning/strong
analysis/fast
verification/independent
local/private
```

Aliases are configurable policies, not hard-coded assumptions about model quality.

---

# 7. Intelligent Routing

Locus routes based on declared requirements, live state, and operator-defined objectives.

### Routing inputs

A routing decision may consider:

- Required API capabilities.
- Accepted models and providers.
- Client-specific permissions.
- Available credentials and accounts.
- Provider health and circuit state.
- Model context and output limits.
- Observed time to first token.
- Observed generation throughput.
- Current queue depth and admission availability.
- Pricing and remaining budgets.
- Task classification.
- Privacy and data-egress restrictions.
- Operator preference and pinned routes.
- Historical, qualified task performance.

Routing is deterministic for a given policy snapshot and evidence set. Dynamic signals can change the result, but every decision is attributable to a specific policy version and observation snapshot.

### Routing strategies

| Strategy | Behavior |
|---|---|
| `pinned` | Use one explicitly selected executable model |
| `priority` | Try authorized targets in configured order, subject to safe failure semantics |
| `lowest_cost` | Prefer qualifying targets with the lowest estimated cost |
| `lowest_latency` | Prefer qualifying targets with the lowest observed latency |
| `balanced` | Optimize a configured latency/cost/reliability objective |
| `capability` | Choose based on required features |
| `adaptive` | Select using qualified, current performance and capacity evidence |
| `parallel` | Execute across multiple targets concurrently |
| `quorum` | Seek a configured degree of independent agreement |
| `ensemble` | Execute and synthesize multiple results |
| `shadow` | Run controlled comparisons without changing the primary result |
| `canary` | Route a bounded workload fraction to a candidate target |

Routing never bypasses client authorization, credential policy, provider restrictions, or spending limits.

---

# 8. Independent Concurrency and Resource Scheduling

**Locus treats concurrency isolation as a correctness guarantee, not just a performance optimization.**

A request targeting one provider must not consume another provider's dedicated model or account concurrency capacity.

### Hierarchical capacity ownership

```text
HOST SAFETY ENVELOPE
    │
    ├── PROVIDER A
    │     ├── ACCOUNT A1
    │     │     ├── MODEL X
    │     │     └── MODEL Y
    │     └── ACCOUNT A2
    │           └── MODEL X
    │
    ├── PROVIDER B
    │     └── ACCOUNT B1
    │           ├── MODEL Z
    │           └── MODEL Q
    │
    └── LOCAL INFERENCE
          ├── GPU WORKER
          └── CPU WORKER
```

Each resource domain has explicit ownership of its capacity, queues, cooldowns, concurrency limits, and governor observations.

The same model identifier on two providers does not imply shared capacity.

Two aliases backed by the same upstream account do not receive fictitiously independent rate limits.

### Shared resources

Some resources are necessarily shared:

- Host CPU and memory.
- File descriptors and network interfaces.
- The gateway's HTTP worker or event-loop capacity.
- Storage and accounting services.
- Shared upstream accounts or credential pools.

Locus models these separately from model-specific capacity.

Where host capacity must be shared, the scheduler supports guaranteed provider reservations, fair borrowing of idle capacity, and explicit overload behavior.

**A busy provider cannot exhaust another provider's guaranteed minimum simply by starting earlier.**

### Admission lifecycle

Every physical execution receives an atomic capacity reservation.

A reservation belongs to its original capacity domain and policy generation. It is released exactly once.

Retries acquire new physical-attempt admission after releasing prior physical capacity, without starting a second logical request.

Queued work is cancellable and does not occupy upstream execution slots.

### Adaptive concurrency governor

The governor independently adjusts eligible model capacity using trustworthy observations:

- Provider-reported output-token throughput.
- Time to first semantic event.
- Upstream service duration.
- Provider-specific throttling.
- Error rates and recovery behavior.
- Saturation and queue pressure.

It never uses downstream-client slowdown as an unqualified indication of upstream model congestion.

It never mixes estimated token counts with provider-reported usage as though both had equal provenance.

Every contraction and recovery includes a recorded reason.

---

# 9. Streaming Engine

Locus supports first-class streaming across providers and API dialects.

Each active stream is independently owned, bounded, cancellable, and observable.

### Streaming guarantees

**Incremental delivery.** Data is forwarded as usable output becomes available, subject to configured precommit verification.

**Protocol correctness.** SSE, JSON, and other supported streaming formats are parsed according to their actual framing rules.

**Backpressure.** A slow downstream client cannot force unbounded buffering.

**Cancellation propagation.** A disconnected or cancelled client releases all safely releasable resources and terminates unnecessary upstream work where supported.

**Terminal-state verification.** A transport EOF is not automatically equivalent to a successful model completion.

**Commitment integrity.** After successful downstream headers or content have been committed, Locus cannot fabricate a second HTTP response or silently replay the request.

**Independent stream scheduling.** Streams belonging to different provider/model capacity domains are not serialized through a single global stream-processing lock.

### Precommit verification

Some providers can return an apparently successful HTTP 200 while their streaming payload contains only a placeholder, transient failure, incomplete response, or unusable initialization.

Locus can hold a bounded prefix until it has sufficient evidence to safely commit downstream output.

The precommit controller has explicit outcomes:

```text
HOLD
COMMIT
REJECT
INCOMPLETE
CLASSIFICATION_ERROR
```

It uses one incremental frame parser and one terminal-classification authority.

A watchdog may signal a timeout, but only the request's delivery owner writes downstream.

### Stream integrity evidence

Every stream produces a delivery receipt recording:

- Upstream execution status.
- Provider terminal event.
- Bytes received.
- Bytes delivered.
- Header commitment.
- Output commitment.
- Client cancellation.
- Truncation or framing errors.
- Usage-report provenance.
- Final delivery classification.

A successful provider execution and a successful client delivery are distinct facts.

---

# 10. Reliability and Failure Management

Locus distinguishes failures by cause, scope, and whether an operation may have executed.

### Failure categories

```text
CLIENT_ERROR
AUTHORIZATION_DENIED
CREDENTIAL_UNAVAILABLE
RATE_LIMITED
QUOTA_EXHAUSTED
PROVIDER_UNAVAILABLE
PROVIDER_OVERLOADED
TRANSPORT_FAILURE
STREAM_INCOMPLETE
PRECOMMIT_REJECTED
BUDGET_DENIED
ROUTE_DISABLED
CANCELLED
UNKNOWN_EXECUTION
ACCOUNTING_UNCERTAIN
```

Categories determine which recovery operations are legal.

### Retries

Retries are governed by the logical request coordinator.

A retry requires:

1. Authorization under the current request policy.
2. Provider and operation-level retry eligibility.
3. Verified execution and delivery state.
4. Remaining retry/time budget.
5. Valid credential and routing state.
6. Fresh physical admission.
7. Adequate remaining spending authority.

A request that may already have executed is never blindly replayed.

A request that has committed downstream output cannot be restarted as if nothing happened.

### Circuit breakers

Circuit breakers operate at the narrowest justified scope.

A failure on one model does not automatically open another model's circuit.

An account-level quota exhaustion affects the account's eligible routes.

A provider-wide outage can degrade the provider when evidence supports that scope.

Recovery probes are bounded and paced, with a clear transition from open to half-open to closed.

### Fallback

Fallback is never an unconditional response to errors.

A fallback target must independently satisfy:

- Authorization.
- Capability requirements.
- Data-egress policy.
- Credential eligibility.
- Budget eligibility.
- Retry safety.

Uncertain execution and committed output block fallback unless a specific protocol supplies a verified safe continuation mechanism.

---

# 11. Credential Authority

Locus centrally manages upstream credentials without exposing them to clients.

### Credential capabilities

- Distinct provider and account bindings.
- Versioned credentials.
- Atomic credential installation and rotation.
- In-flight credential leases.
- Explicit account sharing.
- Credential-scoped rate limiting.
- Quota exhaustion tracking.
- Authentication-failure quarantine.
- Durable health exclusions.
- Operator-controlled requalification.
- Auditable lifecycle events.

Credential identities and secret values are different objects.

Two names that resolve to the same actual upstream credential do not create independent spending or health domains.

### Credential isolation

A client authenticates to Locus using its own identity.

Locus selects an upstream credential only after authorization and target resolution.

Client gateway credentials are never forwarded as upstream credentials on managed routes.

One client cannot select another client's credential, account, budget, or provider authorization.

### Rotation

Rotation does not terminate valid in-flight leases without an explicit revocation policy.

New requests use the promoted version. Old requests finish under their pinned credential version where allowed.

Revocation and quota exhaustion are enforceable at the next authorized dispatch boundary.

### Failure policy

Credential-health uncertainty is never silently interpreted as a healthy managed credential under strict policy.

Durability failures become explicit degraded-readiness conditions.

Credential health is keyed to the precise provider/account/credential-version scope required by its upstream semantics.

---

# 12. Security Architecture

Locus assumes that client input, upstream responses, provider metadata, model output, and external configuration may be hostile or malformed.

### Authentication

Locus supports authenticated client identities using scoped gateway credentials or explicitly configured stronger identity mechanisms.

Every client receives a stable identity and a defined authorization policy.

### Authorization

Permissions may constrain:

- Providers and models.
- Specific provider accounts.
- Route aliases.
- Maximum spending.
- Concurrency and request rates.
- Maximum request and response sizes.
- Tool-capability forwarding.
- Data-egress destinations.
- Advanced orchestration strategies.
- Administrative operations.

Authorization is checked before request-body processing where feasible, and again when target-specific authority becomes known.

### Outbound network policy

Upstream destinations are validated against explicit provider bindings.

Locus blocks unauthorized destination changes, redirects, credential-bearing cross-origin forwarding, and disallowed private-network access.

A custom provider endpoint must be explicitly authorized.

DNS resolution, redirects, and connection establishment are treated as part of the destination security boundary.

### Data security

Locus protects:

- Gateway credentials.
- Upstream API keys.
- Prompt and tool content in logs.
- Sensitive response data.
- Authorization headers.
- Account-identifying diagnostics where required.
- Credential rotation material.

Content-free diagnostics remain usable without revealing secrets.

### Remote access

Locus listens on loopback by default.

Remote access is enabled through an explicitly configured secure transport, such as an authenticated tunnel, private network, or properly secured reverse proxy.

A public endpoint never becomes trusted merely because it uses HTTPS.

Remote exposure requires appropriate authentication, TLS, origin controls, resource limits, and administrative endpoint separation.

### Administrative control

Administrative commands use a separate protected control channel.

Client inference credentials do not grant administrative authority.

Sensitive administrative operations are authenticated, authorized, logged, and individually attributable.

---

# 13. Durable Accounting and Spending Control

Locus distinguishes logical requests, physical provider attempts, and chargeable executions.

### Accounting model

```text
LOGICAL REQUEST
    │
    ├── Budget preflight
    │
    ├── PHYSICAL ATTEMPT 1
    │     ├── Admission reservation
    │     ├── Possible upstream dispatch
    │     └── Recorded usage / uncertainty
    │
    ├── PHYSICAL ATTEMPT 2
    │     ├── New admission reservation
    │     ├── Possible upstream dispatch
    │     └── Recorded usage / uncertainty
    │
    └── LOGICAL SETTLEMENT
          ├── Known spending
          ├── Remaining reservation release
          └── Uncertain liabilities retained
```

### Accounting guarantees

- Logical request rates are charged once per logical request.
- Physical execution attempts are recorded individually.
- Spending reservations are never released based on an unsupported assumption that execution did not occur.
- Unknown outcomes retain conservative financial liability.
- Usage estimates are explicitly distinguished from provider-reported counts.
- Settlement is idempotent and durable.
- Crash recovery preserves unresolved attempts.
- Processes cannot independently enforce the same spending pool without shared reservation authority.

### Budgets

Budgets can apply at the following scopes:

```text
Global
Provider
Account
Client
Model
Workflow
Session
Task
```

Supported controls include daily/monthly ceilings, per-request limits, token limits, concurrency limits, and policy-defined hard or soft thresholds.

Pricing is provider-, model-, and version-specific, with effective dates and usage-unit provenance.

Locus never claims exact spending where provider billing information is unavailable.

---

# 14. Multi-Model Intelligence Orchestration

Locus is not limited to selecting one model.

It can execute a task against several providers and combine their results under an explicit orchestration contract.

### Parallel execution

A client can request independent responses from multiple models:

```bash
locus run \
  --strategy parallel \
  --models meta/model-a,fi/model-b,openrouter/model-c \
  --task "Analyze this implementation."
```

Each branch receives its own execution identity, admission reservation, credential binding, stream, outcome, and accounting record.

A failure in one branch does not inherently fail the others.

### Synthesis strategies

**Comparison**

Preserves each model's original response and produces a structured comparison.

**Majority/quorum**

Determines whether independently produced answers satisfy a defined agreement criterion.

**Adjudication**

Uses a designated authorized model or verifier to assess conflicting results against available evidence.

**Weighted fusion**

Combines results using a configurable weighting function.

**Specialist routing**

Decomposes work into distinct authorized subtasks assigned to models with relevant capabilities.

**Verification**

Runs independent checks against claims, calculations, code changes, or structured outputs.

### Dynamic weighting

Weights may depend on:

- Task category.
- Model performance on comparable verified tasks.
- Historical correctness evidence.
- Response quality under a declared rubric.
- Latency and current capacity.
- Cost and spending limits.
- Agreement and contradiction signals.
- Independent verification outcomes.
- Calibration reliability.

Latency and cost can influence selection and utility, but neither is automatically evidence of correctness.

Agreement among models is not proof that an answer is correct.

Where truth cannot be independently established, Locus preserves uncertainty rather than manufacturing confidence.

### Example execution

```text
TASK: Review a proposed code change

Meta Model A       COMPLETED
FI Model B         COMPLETED
OpenRouter Model C COMPLETED

Agreement: 2 of 3
Contradictions: 1 material
Independent tests: 8 passed, 1 failed

SYNTHESIS: CHANGES REQUIRED

Reason:
Model C identified an unhandled cancellation
path. Independent execution reproduced it.

Evidence:
verification-run-1842
```

### Multi-model streaming

Parallel streams are kept independent until they are combined by the orchestration layer.

Clients may receive an explicit multiplexed event format containing:

```text
branch.started
branch.delta
branch.completed
branch.failed
verification.started
verification.completed
synthesis.delta
synthesis.completed
```

Standard OpenAI-compatible clients receive a valid single response format instead. They are never sent a proprietary mixed-provider stream unless they explicitly request and support it.

---

# 15. Batch and Asynchronous Execution

Locus supports several execution modes.

### Interactive

Low-latency inference intended for active clients.

### Background job

A durable local job that can be submitted, inspected, cancelled, and retrieved later.

### Provider-native batch

Uses provider-supported batch APIs when available and authorized.

### Gateway-managed batch

Schedules many individual provider requests as a durable workload when the upstream does not provide native batch support.

These modes have different latency, availability, and cost characteristics. Locus does not represent gateway-managed parallel requests as provider-native batch execution.

Long-running jobs preserve progress, cancellation, retries, intermediate receipts, and spending state across supported restarts.

---

# 16. Operator Experience

Locus provides three complementary interfaces.

## Command-line interface

The CLI is the primary interface for scripting and administration.

```bash
locus status
locus providers
locus models
locus routes
locus clients
locus metrics
locus costs
locus health
```

Operator actions use `locusctl`.

```bash
locusctl route disable jev
locusctl route enable jev

locusctl drain
locusctl undrain

locusctl credential rotate openrouter/account-main
locusctl governor inspect meta/model-a
locusctl diagnose --last 30m

locusctl stop --grace 30s
```

Commands return explicit outcomes and machine-readable output.

Administrative changes are verified against the currently installed policy generation.

## Terminal dashboard

The TUI displays:

- Provider health.
- Active model streams.
- Queue depth and admission wait.
- Per-model effective concurrency.
- Circuit breakers and rate limits.
- Credential health.
- Request throughput.
- Input/output token rates.
- Cache usage and provenance.
- Spending.
- Errors and retry outcomes.
- Governor contractions and recovery.
- Service and deployment state.

It can inspect individual requests without exposing sensitive content.

## Web interface

The WebUI exposes the same operational capabilities through an authenticated interface.

Major views:

| View | Purpose |
|---|---|
| Overview | Overall gateway state and live health |
| Providers | Configured upstreams and accounts |
| Models | Availability, capabilities, and limits |
| Traffic | Live requests, queues, streams, and throughput |
| Routing | Policies, aliases, and decisions |
| Orchestration | Parallel tasks, branches, synthesis, and verification |
| Credentials | Binding and rotation metadata; never raw keys |
| Security | Clients, permissions, denials, and audit events |
| Accounting | Usage, budgets, costs, and unresolved liabilities |
| Operations | Reload, drain, stop, release inspection, and diagnostics |
| Diagnostics | Correlated execution traces and bottleneck attribution |

The WebUI is a separate presentation surface, not another routing or policy authority.

---

# 17. Configuration

Locus uses declarative configuration with validated schemas.

A fully configured installation remains understandable without editing source code.

Illustrative target-state configuration:

```toml
[gateway]
name = "locus"
bind = "127.0.0.1"
port = 18769
profile = "production"

[security]
require_client_identity = true
allow_public_bind = false
allow_credential_passthrough = false
require_operator_auth = true
outbound_destinations = "allowlisted"

[execution]
max_active_requests = 128
max_queue_wait_seconds = 30
default_timeout_seconds = 120
retry_unknown_execution = false

[concurrency]
isolation = "provider_account_model"
fair_scheduling = true
allow_capacity_borrowing = true
protect_provider_reservations = true

[streaming]
enabled = true
incremental_framing = true
backpressure = true
precommit_verification = true
max_buffered_bytes_per_stream = 1048576

[accounting]
enabled = true
durable = true
uncertain_spend_policy = "retain"

[observability]
enabled = true
content_logging = false
metrics = true
traces = true

[[providers]]
id = "meta"
adapter = "meta"
credential_ref = "credentials/meta/main"

[[providers]]
id = "freeinference"
adapter = "freeinference"
credential_ref = "credentials/fi/production"

[[providers]]
id = "openrouter"
adapter = "openrouter"
credential_ref = "credentials/openrouter/main"

[[models]]
alias = "coding/default"
provider = "meta"
model = "model-a"

[[models]]
alias = "reasoning/strong"
provider = "freeinference"
model = "model-b"

[routes.coding]
strategy = "priority"
targets = [
  "coding/default",
  "reasoning/strong"
]

[orchestration.review]
strategy = "ensemble"
minimum_completed = 2
verification = "independent"
merge_policy = "evidence_weighted"
```

This configuration is a proposed full-product interface, not a claim that existing versions support the illustrated TOML schema.

### Configuration lifecycle

Locus supports:

- Schema validation.
- Dry-run planning.
- Effective-policy previews.
- Configuration generation IDs.
- Atomic publication.
- Rollback of rejected candidates.
- In-flight generation pinning.
- Nonsecret configuration fingerprints.
- Administrative audit trails.

Configuration changes cannot silently alter an already executing attempt's provider, credential, or accounting authority.

---

# 18. Observability and Diagnostics

Locus treats observability as part of correctness.

A gateway must be able to explain **where time was spent and why a request succeeded, failed, or waited**.

### Request trace

```text
Request: req-01982
Client: muse-code
Model: coding/default
Target: meta/main/model-a

Authentication       0.2 ms
Routing              0.4 ms
Budget preflight     0.6 ms
Admission wait       1.8 ms
Credential binding   0.3 ms
Upstream connection  8.2 ms
Upstream first event  312 ms
Generation           1,240 ms
Delivery             3.1 ms
Settlement           0.8 ms

Outcome: COMPLETED
Attempts: 1
Downstream: COMMITTED_COMPLETE
Usage: PROVIDER_REPORTED
```

Metrics distinguish:

- Gateway queue delay.
- HTTP worker contention.
- Upstream connection establishment.
- Provider first-byte and semantic-first-event delay.
- Provider service time.
- Stream processing overhead.
- Downstream write blocking.
- Retry/backoff delay.
- Accounting settlement delay.

### Attribution

An error or slowdown can be attributed to a bounded scope:

```text
host
gateway
client
provider
account
model
credential
route
transport
delivery
accounting
```

A model governor's contraction is accompanied by the exact observation basis, sample window, prior limit, new limit, and recovery policy.

### Privacy

Prompts, secrets, and response contents are excluded from default operational logs.

Metrics, timings, counts, policy identities, and provenance remain available in safe, structured forms.

---

# 19. Operational Lifecycle

Locus is a managed service with explicit operating states.

```text
STOPPED
STARTING
READY
DEGRADED
DRAINING
STOPPING
BLOCKED
```

Readiness represents the ability to serve configured core workloads safely, not merely the existence of an HTTP listener.

### Startup

Before accepting traffic, Locus verifies:

- Executable artifact integrity.
- Configuration validity.
- Credential binding policy.
- Required dependencies.
- Accounting ownership.
- Persistent state compatibility.
- Provider adapter installation.
- Control channel availability when required.
- Required security and health policy state.

### Graceful drain

Drain stops new execution admission while permitting existing requests to finish within the configured policy.

Queued and retrying requests receive explicit cancellation or continuation decisions.

### Shutdown

Shutdown follows one authoritative sequence:

1. Mark the service draining.
2. Stop admission of new work.
3. Signal cancellable waits and pending background operations.
4. Stop accepting HTTP requests.
5. Wait for active executions within a bounded grace period.
6. Persist execution outcomes and uncertain liabilities.
7. Close owned resources and settle claims when safe.
8. Report the actual shutdown result.

An incomplete drain is never reported as completed shutdown.

### Recovery

After interruption, Locus reconstructs durable execution state and reconciles unresolved provider attempts.

It never assumes an interrupted outbound request was not executed.

---

# 20. Deployment and Release Integrity

Locus releases are immutable, qualified artifacts.

Each release records:

- Product version.
- Git source revision.
- Source-tree digest.
- Artifact digest.
- Dependency-lock digest.
- Configuration fingerprint.
- Runtime policy generation.
- Interpreter/runtime version.
- Compatible state-schema versions.
- Release qualification evidence.

### Deployment models

**Local workstation**

A single local service serving desktop agents and applications.

**Dedicated server**

A managed host serving multiple authenticated clients.

**Private remote access**

A single gateway accessed through explicitly secured private networking or authenticated tunneling.

**Distributed execution**

Multiple execution nodes controlled by one authoritative policy/accounting domain, with durable coordination and fencing where shared spending or admission state requires it.

### Rollback

Rollback restores an earlier executable artifact without pretending durable state has reverted.

Schema compatibility, credential-health state, spending liabilities, and in-flight ownership are validated independently.

An older binary cannot take ownership of newer state it does not understand.

---

# 21. Runtime and Performance

Locus uses Python as its primary policy, orchestration, and control implementation.

Its execution architecture is designed around explicit thread ownership, bounded state, and minimal shared mutable hot-path work.

The supported runtime matrix may include qualified conventional CPython and free-threaded CPython builds.

Free-threading is not assumed to provide correctness or faster networking by itself.

### Performance objectives

- Independent provider scheduling.
- Low-overhead request routing.
- Bounded per-stream memory.
- Minimal SSE parsing overhead.
- Controlled upstream connection reuse.
- Cancellation-aware I/O.
- Predictable behavior under load.
- Measurable tail-latency and throughput performance.

A native data-plane implementation, including Go or Rust, may be introduced if controlled benchmarks demonstrate a worthwhile improvement.

Such a data plane remains subordinate to the existing authoritative policy, credentials, lifecycle, and accounting contracts.

**Locus does not become a multi-language platform merely for architectural novelty.**

---

# 22. Extensibility

Locus exposes stable interfaces for providers, policies, tools, and orchestration.

### Provider adapter SDK

Implement a new provider without modifying the central request coordinator.

Adapters expose capabilities, serialization, response parsing, terminal semantics, usage evidence, and error classification.

### Routing policies

Custom routing logic can select among already-authorized targets but cannot bypass the authorization engine.

### Verification plugins

Independent verifiers can attach structured evidence to an orchestration result.

### Client SDKs

Applications can integrate using standard API-compatible clients or a native Locus SDK for advanced features such as multiplexed streaming, parallel execution, and rich result provenance.

### Events

Locus emits typed operational events for routing, credential health, admission, attempts, settlement, governor changes, and orchestration completion.

Events are structured, bounded, sanitized, and versioned.

Extensions are sandboxed or explicitly trusted according to their privileges.

---

# 23. Reliability Invariants

The fully implemented product must satisfy these invariants.

1. **No unauthorized dispatch.** No upstream operation occurs before required identity, policy, credential, and budget authorization.

2. **No credential substitution.** A missing or exhausted credential cannot silently fall back to a different account or client's key.

3. **No false independence.** Routes sharing actual upstream quotas or spending authority share the relevant account state.

4. **No hidden cross-provider capacity theft.** A provider cannot consume another provider's reserved admission resources.

5. **No unsupported capability translation.** Required semantics are preserved or the request is rejected.

6. **No unsafe replay.** Potentially executed or committed operations are not retried without verified safety.

7. **No fabricated completion.** EOF, HTTP 200, or partial content alone do not establish terminal success.

8. **No double settlement.** Attempts, reservations, and spending are reconciled exactly once under durable ownership.

9. **No silent uncertainty resolution.** Missing evidence remains unknown or explicitly conservatively accounted for.

10. **No secret exposure.** Sensitive credentials and content do not enter ordinary diagnostics or unauthorized downstream output.

11. **No unbounded stream memory.** Every stream has defined buffering and cancellation limits.

12. **No misleading operational success.** Readiness, shutdown, deployment, and recovery report their actual state.

13. **No unqualified governor feedback.** Model capacity decisions use attributable, compatible observations.

14. **No mixed-generation execution.** An in-flight execution remains bound to the generation that authorized its work.

15. **No unverified release activation.** The running artifact must match the qualified release evidence.

---

# 24. Testing and Verification

Locus uses multiple independent assurance layers.

### Unit verification

Pure policy functions, parsers, state machines, and accounting calculations.

### Integration verification

Full request lifecycles against deterministic mock upstreams.

### Adversarial verification

Malformed framing, oversized requests, credential confusion, concurrency races, partial execution, and corrupted durable state.

### Concurrency verification

Provider saturation, model isolation, slow readers, cancellation storms, simultaneous reloads, and mixed request types.

### Failure injection

Connection resets, partial sends, timeouts, quota failures, storage errors, process termination, and restart recovery.

### Artifact qualification

Tests run against the installed release artifact, not solely a development checkout.

### Performance qualification

Benchmark results include p50/p95/p99 latency, throughput, CPU, memory, contention, and the effect of saturated providers on unrelated workloads.

### Live qualification

Limited, controlled tests establish real provider interoperability without treating mock behavior as proof of upstream production behavior.

A successful test run is necessary but not sufficient.

A release is ready when its specified invariants are supported by executed evidence on the artifact being deployed.

---

# 25. Explicit Non-Goals

Locus does **not** attempt to become:

- An AI model itself.
- A foundation-model training platform.
- A replacement for every native provider API.
- A general-purpose container orchestrator.
- A social network, marketplace, or hosted prompt-sharing service.
- A full autonomous coding agent.
- A universal truth engine that can guarantee the correctness of model output.
- An unrestricted arbitrary HTTP proxy.
- A credentials broker that silently substitutes access between users.
- A system that sacrifices security or accounting correctness to maximize throughput.
- A multi-language rewrite project without measured technical justification.

Its purpose is to provide reliable, secure execution infrastructure and optional intelligence orchestration.

It does not need to absorb the applications that depend on it.

---

# 26. Product Success Criteria

The finished Locus product is judged by externally observable results.

**For developers:** existing clients can connect through one endpoint with minimal configuration, without losing required capabilities.

**For operators:** provider health, capacity, cost, routing, and failures are visible and controllable.

**For security:** clients and upstream credentials remain isolated under adversarial conditions.

**For reliability:** partial execution, timeouts, retries, and shutdown never silently produce false completion or incorrect spending state.

**For performance:** independent providers deliver their expected service levels even when another provider is saturated, within declared shared-host resource constraints.

**For orchestration:** parallel inference and synthesis produce traceable, verifiable decisions rather than unsupported agreement scores.

**For maintenance:** changes to providers, policies, interfaces, or runtime engines do not require rewriting the execution lifecycle.

**For deployment:** one frozen artifact can be qualified, deployed, inspected, and rolled back without ambiguity about what is running.

---

# 27. The End State

Locus should eventually make the following entirely ordinary:

```bash
locus serve
```

Five providers become available through one local endpoint.

Muse uses Meta as its preferred coding model.

Hermes uses its configured inference profiles.

Jeverb uses a separate, explicitly authorized credential and spending policy.

Other agents can route to FreeInference, OpenRouter, or local models.

Every model maintains its own concurrency and health domain.

Every client has independent authorization and accounting.

A slow provider does not silently damage another provider's service.

A failed stream does not masquerade as completed output.

A quota-exhausted key stops being dispatched until its actual recovery condition is satisfied.

An operator can see what is happening, understand why, and safely change it.

And when several models are useful, Locus can execute them concurrently, preserve their independent evidence, identify contradictions, verify what can be verified, and return a synthesized result whose provenance is inspectable.

All without requiring applications to manage five different sets of APIs, credentials, queues, transports, and failure semantics.

---

## LOCUS

**One endpoint. Independent providers. Explicit authority. Verifiable execution.**

*Infrastructure for intelligence, without surrendering control of it.*

