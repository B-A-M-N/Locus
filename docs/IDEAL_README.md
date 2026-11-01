The current README describes something substantially broader than a FreeInference rate-limit governor.

Locus is intended to be a local, provider-aware AI inference gateway that controls how multiple clients access models, credentials, capacity, and upstream services through one coordinated execution boundary.

Its central purpose is to make inference traffic reliable, efficient, accountable, secure, and predictable, without requiring every client to implement its own scheduling, retry, routing, and credential-management logic.

Below is the idealized README derived from the supplied document. It describes the intended complete system, not a claim that every component is currently operational.&#x20;

Pasted text.txt



# Locus

### Local AI Inference Gateway, Traffic Governor & Resource Coordinator

Locus is a self-hosted, localhost-first AI inference gateway that provides a single, coordinated access point for AI models and inference providers.

It sits between AI applications and inference services, managing request admission, concurrency, routing, credentials, rate limits, streaming, retries, usage accounting, and operational visibility.

Instead of allowing every AI client to independently compete for provider capacity, Locus coordinates their traffic through a shared set of policies and resource limits.

**The objective is simple: make the best practical use of available inference capacity while protecting correctness, reliability, security, and client responsiveness.**

Locus is not an inference engine or an AI agent. It is the infrastructure that manages how applications use inference engines and provider APIs.

## 1. What Locus Does

Locus provides a common inference access layer for multiple applications, models, providers, and credentials.

It is responsible for:

- Receiving and forwarding inference requests.
- Identifying the requesting application.
- Selecting the configured provider, account, credential, and model.
- Coordinating concurrency across clients and routes.
- Managing request queues and priorities.
- Adapting traffic to observed provider capacity.
- Handling rate limits, overload, and upstream failures.
- Preserving streaming response behavior.
- Preventing unsafe retries and duplicate generations.
- Enforcing configured access restrictions.
- Managing isolated provider credentials.
- Measuring inference usage and associated costs.
- Exposing system health, request activity, and operational diagnostics.
- Providing local administrative and configuration controls.

Locus centralizes these responsibilities so individual clients do not need to independently solve the same problems.

## 2. How Locus Fits Into the System

```
AI Applications and Coding Agents
            |
            v
     Locus Local Gateway
            |
            +-- Client Identity & Authorization
            |
            +-- Model & Route Resolution
            |
            +-- Credential Selection
            |
            +-- Shared Admission Controller
            |
            +-- Priority & Fairness Scheduler
            |
            +-- Provider Health & Rate Limits
            |
            +-- Request Lifecycle & Streaming
            |
            +-- Usage, Cost & Observability
            |
            v
     Provider Adapters
            |
            +-- FreeInference
            +-- OpenRouter
            +-- OpenAI / Compatible APIs
            +-- Anthropic
            +-- NVIDIA NIM
            +-- Ollama
            +-- llama.cpp
            |
            v
       AI Models
```

Applications communicate with Locus through supported API interfaces. Locus then processes each request according to the configured route, identity, and resource policies before forwarding it upstream.

Provider adapters account for differences between supported services without requiring Locus to treat every provider as identical.

Locus coordinates traffic locally. It does not claim to synchronize rate-limit reservations across independent machines.

## 3. Client and API Compatibility

Locus supports applications using OpenAI-compatible, Anthropic-compatible, and OpenAI Responses API interfaces.

Its documented client examples include Claude Code, Codex, OpenCode, and other compatible applications.

Supported API surfaces include:

| Interface                  | Purpose                                |
| -------------------------- | -------------------------------------- |
| `/v1/chat/completions`     | OpenAI-compatible inference            |
| `/v1/messages`             | Anthropic-compatible inference         |
| `/v1/responses`            | Responses API inference                |
| `/v1/models`               | Model discovery                        |
| `/jev/v1/models`           | OpenRouter model discovery for Jev     |
| `/jev/api/alpha/decisions` | Typed Jev decisions through OpenRouter |

Clients select Locus as their API endpoint instead of communicating directly with the corresponding upstream service.

Where supported, applications retain their native request and response formats. Locus should not silently discard requested model capabilities or reinterpret incompatible features as successful requests.

## 4. Shared Traffic Admission and Concurrency

Locus maintains a coordinated view of active inference traffic.

Requests are admitted according to available capacity and configured limits rather than being forwarded immediately without regard to other traffic.

Its admission model distinguishes:

- Gateway-wide concurrency.
- Client concurrency.
- Provider capacity.
- Provider/account-specific capacity.
- Credential usage.
- Model and route concurrency.

These limits serve different purposes and must remain distinguishable.

For example, several applications using the same upstream account should not independently consume more capacity than the gateway permits.

Likewise, one heavily loaded provider should not automatically consume all capacity reserved for other configured providers.

Reservations are acquired when work is admitted and released when it terminates, fails, or is cancelled.

**Admission must reflect actual active work, not merely the number of requests received.**

The system maintains bounded internal state and refuses to claim cross-process coordination where no shared reservation authority exists.

## 5. Adaptive Capacity Management

Locus adapts concurrency according to observed upstream behavior.

Each model begins conservatively, with one in-flight request. Its usable concurrency increases incrementally after stable successful responses demonstrate available capacity.

The system monitors:

- Successful request completion.
- Rate-limit responses.
- Upstream failures.
- Sustained latency pressure.
- Provider and credential availability.
- Circuit-breaker and cooldown state.

When a model or provider demonstrates reduced capacity, Locus contracts the corresponding concurrency allowance.

Recovery is controlled rather than immediate. A degraded route can resume through limited probes and gradually restore capacity when successful upstream responses justify doing so.

Locus should avoid both unnecessary serialization of healthy requests and flooding an upstream service with concurrency it cannot sustain.

Adaptive capacity is constrained by configured gateway, provider, account, and model ceilings.

## 6. Request Scheduling, Fairness, and Priority

Locus schedules competing requests rather than treating every request as equally urgent.

The documented scheduling order is:

1. Primary interactive inference.
2. Required supporting work.
3. Optional or background work.

The scheduler also enforces fairness so one application cannot indefinitely prevent other applications from receiving service.

Retries yield to fresh interactive requests where appropriate.

Queue admission has a bounded waiting period. Requests that cannot be admitted within their allowed budget receive a controlled failure rather than waiting indefinitely.

A client that disconnects while queued has its pending request withdrawn before upstream dispatch.

Background requests may be rejected when the gateway is degraded, preserving remaining capacity for more important work.

Priority privileges are subject to authenticated client policy rather than unrestricted self-declared labels.

## 7. Model Registry and Intelligent Routing

Locus maintains distinct identities for five routing concepts:

| Concept    | Meaning                                                              |
| ---------- | -------------------------------------------------------------------- |
| Provider   | The upstream service or adapter implementation                       |
| Account    | The configured environment owning credentials and rate-limit context |
| Credential | A specific upstream key identity and version                         |
| Model      | The requested or configured inference model                          |
| Route      | The executable destination selected for a request                    |

This separation prevents unrelated provider, credential, and model states from being conflated.

### Model aliases

Locus can expose stable model aliases while resolving them to configured upstream model identities.

Aliases allow a client-facing model name to remain consistent with the configuration used by the gateway.

### Route selection

Routes may be selected according to configured preferences, available credentials, provider health, model capabilities, and authorized fallback rules.

### Conservative fallback

Locus does not arbitrarily replace a requested model.

Fallback is permitted only when expressly configured or when the destination belongs to a declared equivalent model group.

If an appropriate destination is unavailable, Locus refuses the substitution rather than silently sending work to a different model.

Once a request is dispatched, its selected execution target remains pinned for the duration of that logical request.

**Routing is policy-driven, not an invitation to silently change model behavior.**

## 8. Provider Integration and Capability Preservation

Locus supports multiple provider implementations through dedicated adapters.

The documented adapters include FreeInference, OpenAI, generic OpenAI-compatible services, Anthropic, OpenRouter, NVIDIA NIM, Ollama, and llama.cpp.

Each adapter is responsible for its provider's specific:

- Authentication mechanism.
- API endpoint conventions.
- Streaming and terminal-event semantics.
- Error classification.
- Token usage reporting.
- Supported model capabilities.

Provider errors are normalized into common categories, including authentication failure, rate limiting, quota exhaustion, overload, invalid requests, upstream outages, protocol violations, capability errors, and unknown failures.

Locus distinguishes between features supported by a particular provider and those that cannot be preserved.

Requests involving tools, structured outputs, reasoning, streaming, or multimodal content must not be silently downgraded if the selected adapter cannot support them correctly.

An unsupported feature produces an explicit capability error.

Locus preserves provider-specific response information needed by clients, including applicable rate-limit metadata and request identifiers.

## 9. Rate-Limit Management and Failure Recovery

Locus coordinates responses to upstream throttling and failures.

### Rate limiting

When an upstream service returns HTTP 429, Locus examines the available evidence to determine whether the restriction applies to a model, credential, account, or broader route.

A model-specific cooldown is used only when provider evidence supports that scope.

When the scope cannot be established, Locus applies conservative restrictions rather than assuming that unrelated models are unaffected.

Cooldowns are bounded, tracked, and reflected in operational status.

### Circuit breakers

Repeated qualifying upstream failures can open a circuit and temporarily suspend dispatch to the affected route.

Circuits recover through controlled half-open probes.

This prevents clients from repeatedly sending requests into a known failing upstream service.

### Graceful degradation

Failures should affect the smallest scope justified by reliable evidence.

An optional provider failing should not automatically make an otherwise usable gateway unavailable.

### Controlled recovery

Locus uses paced recovery and bounded backoff to avoid a thundering herd after outages and cooldowns.

The goal is to resume useful throughput without immediately recreating the failure conditions.

## 10. Safe Retries and Request Correctness

Inference generation is treated as potentially non-idempotent.

A failed HTTP request does not necessarily mean the upstream model never executed.

Locus distinguishes a logical request from its physical upstream attempts.

A logical request has a defined lifecycle:

```
RECEIVED
   |
AUTHORIZED
   |
ROUTED
   |
QUEUED
   |
ADMITTED
   |
DISPATCHED
   |
RESPONSE_STARTED
   |
COMPLETED
```

Other terminal outcomes include rejected, cancelled, failed, and uncertain.

Locus owns its internal retry policy and enforces absolute request budgets.

A request can be replayed automatically only when the available evidence establishes that its previous execution did not occur.

If upstream execution may have occurred but the outcome is unknown, Locus records an uncertain outcome.

Once client-visible output has been committed, the request cannot be automatically replayed.

Locus also uses request-size-aware retry budgets and protects upstream capacity from repeated identical large requests after qualifying failures.

**Locus must never turn uncertainty into an additional potentially billable generation merely to make an error disappear.**

## 11. Streaming and Response Lifecycle

Locus supports streamed inference responses, including server-sent events.

It manages the lifecycle from upstream response initiation through downstream completion, cancellation, or failure.

Its streaming responsibilities include:

- Preserving provider response semantics.
- Recognizing provider-specific terminal events.
- Handling text, tool-call, reasoning, usage, terminal, and error events.
- Distinguishing upstream bytes from bytes delivered downstream.
- Enforcing request and stream resource bounds.
- Stopping upstream work promptly after downstream disconnection.
- Avoiding duplicate or artificial completion.
- Preserving existing long-running generation behavior.

### Streaming profiles

Locus supports two documented operating profiles.

**Long-running:** The default behavior, intended to preserve legitimate extended generations and reasoning periods.

**Interactive:** An optional profile that imposes an absolute deadline for receiving qualifying response evidence.

In interactive mode, a stream that produces only non-answer activity beyond the configured deadline may terminate with a typed incomplete outcome.

This prevents indefinite apparent activity from being mistaken for a usable response.

The interactive policy does not expose hidden reasoning or automatically replay the failed generation.

## 12. Credential and Account Management

Locus supports two upstream authentication arrangements.

**Pass-through authentication:** The client provides its upstream credential, and Locus forwards the appropriate authorization to the destination.

**Managed authentication:** Locus selects an upstream credential associated with the configured provider/account environment.

The credential manager supports multiple credentials and versioned rotations.

The documented lifecycle includes registration, staging a replacement, optional provider validation, activation, retirement, revocation, quarantine, expiration, and purging.

In-flight requests retain the credential version assigned when they began.

New requests can use an activated replacement without requiring a gateway restart.

### Credential isolation

Credentials belong to specific provider/account contexts.

Locus must not silently substitute an unrelated credential from another provider or account.

Provider-confirmed authentication and quota failures can exclude the affected credential version from future selection without automatically disabling healthy sibling credentials.

### Secret protection

Managed credentials use private storage, with supported durable protection through an operating-system keyring or encrypted file store.

Credential metadata and audit records are separate from plaintext secret values.

### SeqPass integration

Locus can receive authorized credential handoffs from SeqPass through a local Unix socket.

The receiving identity is checked using operating-system socket credentials, and handoffs update the live credential manager for the specified provider and account.

No public HTTP credential-ingestion endpoint is required.

## 13. Client Identity, Permissions, and Quotas

Locus distinguishes cooperating local applications from authenticated clients.

### Cooperative mode

Applications supply a stable local client label.

These labels support traffic attribution, fairness, and diagnostics, but are not proof of identity.

They cannot safely provide enforceable per-client security restrictions.

### Authenticated mode

Applications present a configured gateway credential.

The authenticated identity determines access privileges and applicable policy.

Permissions may restrict use by:

- Inference traffic authorization.
- Provider.
- Account/environment.
- Requested model.

Unsupported or unauthorized access is rejected before upstream dispatch.

### Client quotas

The documented quota model includes:

- Requests per minute.
- Concurrent requests.
- Daily input-token usage.
- Daily spending.
- Monthly spending.

These represent the intended per-client policy surface. Their complete enforcement requires integration into the live admission and accounting paths.

## 14. Usage Accounting, Cost Tracking, and Budgets

Locus separates raw traffic measurements from provider usage and monetary accounting.

Its usage model distinguishes:

- Upstream and downstream bytes.
- Provider-reported token usage.
- Gateway-estimated token usage.
- Input and output usage.
- Cached input reads and writes.
- Conservative estimates used for admission.
- Actual versus estimated cost.

Usage records retain whether measurements were reported or estimated.

Pricing is provider- and model-specific, with explicit pricing versions.

An unknown model price must not be silently replaced with an unrelated model's price.

The intended budget system tracks spending in a ledger and supports daily and monthly limits, including per-client restrictions.

Budget enforcement should use the accounting system rather than infer cost from raw response size alone.

Token diagnostics and repeated-request fingerprints help Locus estimate admission pressure without storing request bodies in operational logs.

## 15. Observability and Diagnostics

Locus provides operational visibility into the state of inference traffic.

The documented operational views cover:

| View              | Information                                                     |
| ----------------- | --------------------------------------------------------------- |
| Provider health   | Upstream availability and failures                              |
| Credential status | Active, excluded, expired, or otherwise unavailable credentials |
| Route capacity    | Concurrency allowances and active reservations                  |
| Client usage      | Request and resource use attributable to a client               |
| Active streams    | Currently running streamed requests                             |
| Errors            | Upstream and gateway failure classification                     |
| Cost              | Available usage and monetary accounting                         |

Locus also exposes queue depth, priority distribution, cooldown duration, model activity, retry counts, and recent rate-limit or server errors.

### Health reporting

Locus distinguishes process liveness from serving readiness.

Liveness answers whether the gateway process is operating.

Readiness answers whether it can currently serve its required inference traffic.

Optional providers can degrade independently.

Readiness is based on configured routes and observed request outcomes; it does not imply continuous synthetic provider probing.

### Logs and audit records

Request logging is structured and bounded.

Locus records operational metadata without retaining raw prompts or credentials.

The durable audit model includes configuration changes, credential rotations, and access-policy updates.

The monitoring system must report degraded telemetry rather than falsely implying that logging continues successfully after a runtime write failure.

## 16. Local Operations Dashboard

Locus includes a browser-based local dashboard for monitoring the gateway.

The intended operator experience is straightforward:

- See whether the gateway is healthy.
- See active and queued requests.
- See which clients and models are consuming capacity.
- Inspect upstream rate limits, errors, and cooldowns.
- Examine provider availability.
- Review available usage and cost information.
- Inspect supported operational state.
- Change supported admission and retry settings through authenticated configuration reload.

The dashboard is separate from the gateway service and communicates through the local authenticated status and control facilities.

It is an operations interface, not another inference scheduler.

## 17. Configuration and Administration

Locus can be configured through environment variables and a TOML configuration file.

The canonical environment prefix is `LOCUS_*`, with compatibility aliases for earlier gateway names.

Configuration covers providers, accounts, models, routing policy, admission limits, credentials, security, retries, streaming, logging, and operational settings.

Configuration files use secret references instead of embedding literal credentials.

### Validated hot reload

Locus supports loading a complete candidate configuration, validating it, and activating it atomically.

A rejected configuration must leave the previous valid configuration active.

Requests retain the configuration generation they acquired when accepted, rather than mixing policy generations in one execution.

### Local administrative controls

The documented command-line operations include:

```
locus start
locus status
locus dashboard
locus pause
locus resume
locus route pause jev
locus route resume jev
locus stop
```

Administrative operations use authenticated local control mechanisms.

Pausing a route prevents new dispatches to that route without requiring a second gateway instance.

## 18. Security Boundaries

Locus is localhost-first and restricts gateway binding to loopback addresses in the documented deployment model.

Its security responsibilities include:

- Authenticating clients when enforceable identity is required.
- Authorizing requested destinations before upstream contact.
- Restricting which request headers may cross upstream.
- Keeping gateway control credentials out of provider requests.
- Keeping managed provider credentials isolated from client credentials.
- Redacting known secret values from provider responses and diagnostic output.
- Avoiding raw prompt and credential logging.
- Bounding client-controlled request, event, identifier, and telemetry state.
- Restricting credential handoffs through local operating-system authorization.
- Refusing unsupported provider capabilities instead of silently degrading them.
- Preserving request and credential ownership across rotation and reload.
- Using secure transport for upstream credential delivery unless an explicit exception is configured.

Locus is not intended to operate as an unrestricted public reverse proxy.

Its cooperative identity mode is appropriate only within the documented local trust boundary.

## 19. Reliability and Resource Management

Locus is designed for sustained, potentially concurrent AI workloads.

It includes bounded inbound connections, request deadlines, streaming event limits, queue budgets, managed concurrency, circuit breakers, and cleanup of abandoned requests.

Internal client and model tracking must remain bounded even when request identifiers are caller-controlled.

Requests and reservations must be cleaned up reliably through cancellation, failure, timeout, and ordinary completion.

The gateway also supports configurable upstream HTTP connection reuse for eligible provider adapters, avoiding unnecessary connection setup where compatibility has been established.

Operational correctness takes precedence over falsely reporting a request as completed or retrying a request with uncertain execution status.

## 20. Deployment and Packaging

Locus is a self-hosted Python application with a lightweight standard-library gateway core.

Optional packages provide functionality such as encrypted credential storage and keyring integration.

The project documents pinned dependencies, reproducible packaging, explicit provider adapters, and focused test suites.

The shared runaway guard is pinned to a verified source revision and packaged reproducibly for deployment.

Locus is operated as a local gateway service with an optional dashboard, durable state directory, and authenticated administrative controls.

## 21. Scope and Limitations

Locus coordinates inference traffic within its own process and machine.

It does not provide distributed admission coordination across multiple independent installations.

It does not perform model inference itself.

It does not guarantee that an upstream provider will respond quickly.

It does not arbitrarily replace requested models or ignore unsupported model capabilities.

It does not treat caller-declared labels as authenticated identities.

It does not automatically replay inference work when upstream execution may already have occurred.

It does not make incomplete provider usage or pricing information appear authoritative.

It does not convert optional adapter, accounting, or monitoring components into enforced capabilities merely because their modules exist.

The scope of Locus is the responsible coordination of inference traffic, credentials, destinations, resources, and execution outcomes.

## 22. Intended Result

When fully realized, Locus provides one dependable local inference access layer shared by the applications on a machine.

Applications should be able to use their supported provider protocols while Locus transparently handles the operational responsibilities surrounding those requests.

The system should:

- Use available provider capacity effectively.
- Keep independent clients from interfering unnecessarily with each other.
- Avoid preventable rate limits and uncontrolled retry storms.
- Maintain strong credential and account separation.
- Preserve explicit model selection and requested capabilities.
- Handle streaming and uncertain execution correctly.
- Expose enough operational evidence to diagnose failures and capacity problems.
- Enforce configured access and resource policies where supported.
- Remain understandable, maintainable, and practical to operate.

**Locus is the local control plane for AI inference traffic: one place to coordinate access, capacity, routing, credentials, reliability, and accountability across supported clients and providers.**

## Important distinctions from the current README

The idealization above consolidates capabilities the existing document explicitly describes. It does not mean the implementation already satisfies all of them.

The most material qualifications in the supplied README are:

| Capability                                | What the current README actually establishes                                   |
| ----------------------------------------- | ------------------------------------------------------------------------------ |
| Multi-provider adapters and model routing | Available and described as live-path integrated, but parts are opt-in          |
| Hierarchical admission                    | Live integration exists, but not every tracked level is independently enforced |
| Credential management                     | Live-path integration exists, opt-in, with pass-through fallback behavior      |
| Per-client quotas                         | Requests-per-minute and daily input-token caps are enforced conditionally; concurrency and spend also depend on their documented opt-in paths |
| Usage and cost budgets                    | Spend enforcement is live only in durable `enforce` mode with valid pricing and limits; usage remains observed in `observe` mode |
| Request lifecycle                         | A newer deterministic lifecycle exists behind an opt-in switch                 |
| Operational health and views              | Live integration described, but startup configuration is required              |
| Configuration reload                      | Supported through optional authenticated hot reload                            |
| Multi-machine coordination                | Not supported by the documented architecture                                   |

There are also several documentation inconsistencies worth correcting: the README's older security summary claims Locus stores no credentials even though it now has a durable credential manager; its opening description emphasizes FreeInference despite the documented multi-provider infrastructure; and its language about complete observability and quotas overstates what is enabled or enforced by default.

### My assessment of the intended product

I would characterize Locus as having six core responsibilities:

1\. Gateway and routing

Receive compatible inference requests and resolve them to explicitly permitted providers, accounts, credentials, and models.

2\. Capacity and scheduling

Coordinate shared inference resources, control concurrency, prioritize work, and adapt to provider capacity.

3\. Identity and credential isolation

Authenticate clients where needed, enforce permissions, and protect provider/account credential boundaries.

4\. Request lifecycle and resilience

Handle streaming, failures, cancellation, safe retries, cooldowns, circuit breakers, and uncertain execution.

5\. Accounting and observability

Measure traffic, utilization, token usage, costs, health, and errors; enforce supported resource budgets.

6\. Operations and configuration

Make the gateway straightforward to start, monitor, diagnose, configure, and administer locally.

That is the product boundary I would preserve. None of those six requires an additional orchestration framework, generalized agent system, distributed coordinator, or elaborate new abstraction hierarchy.

The primary path to realizing the ideal version of Locus is completing and unifying the capabilities already described—not adding another layer of functionality. In particular, the difference between implemented, enabled, tracked, and enforced needs to disappear wherever the specification actually requires enforcement.
