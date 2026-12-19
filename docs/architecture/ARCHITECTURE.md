# Architecture

Locus is a local inference gateway and control plane. It owns request
admission, provider routing, credential selection, stream delivery, usage
and failure accounting, and operational status. Providers own inference.
Locus is deliberately not a model selector or an autonomous orchestration
agent. (Source: `AGENTS.md`, `gateway/AGENTS.md`.)

## Flow

    coding agents (Claude Code, Codex, OpenCode, Hermes, ...)
            |  OpenAI / Anthropic / Responses dialects
            v
          Locus — bounded admission, generation-pinned routing,
            |     credential isolation, stream delivery with terminal
            |     evidence, content-free accounting
            v
       provider adapters — FreeInference, Anthropic, OpenRouter, Meta,
            |               NVIDIA NIM, Gemini, Bedrock, Groq, Cerebras,
            |               and other OpenAI-compatible hosts
            v
          providers (inference)

## Components and ownership

| Area | Code | Owns |
|---|---|---|
| Entry point | `locus_gateway.py`, `gateway/runtime/entrypoint.py` | Startup wiring; `fi_gateway.py` is a compatibility shim |
| Request lifecycle | `gateway/runtime/coordinator*.py` | Plan, attempt ownership, retry decisions, settlement |
| Admission | `gateway/admission*.py` | Bounded queueing, atomic reservations, exactly-once release |
| Routing | `gateway/router/`, `gateway/config_routes.py` | Destination selection, fallback rules |
| Providers | `gateway/providers/` | Adapter semantics, transport, stream parsing |
| HTTP / streaming | `gateway/runtime/http*.py`, `gateway/streaming*.py` | Delivery, SSE framing, precommit, cancellation, terminal outcomes |
| Credentials | `gateway/credentials/` | Managed credentials, isolation, rotation, health |
| Security | `gateway/security/` | Caller identity, authorization, secret handling |
| Accounting | `gateway/accounting/`, `gateway/runtime/http_budget.py` | Usage provenance, spend preflight, uncertain recovery |
| Observability | `gateway/observability/`, `gateway/runtime/http_attempt_record.py` | Content-free request evidence |
| Dashboard | `gateway/dashboard*.py` | Local operator UI and its session gate (projections only) |
| Batch | `gateway/batch/` | Durable job state; execution reuses the request path |
| Control plane | `gateway/control/`, `gateway/runtime/operator_cli.py` | Authenticated local operator socket and CLI |
| Runtime lifecycle | `gateway/runtime/lifecycle_shutdown.py` | The shutdown order: stop admitting, cancel, stop accepting, bounded drain, settle accounting, reconcile, close |
| Operator account | `gateway/control/admin_accounts.py` | The local administrator account (verifier, password policy, audit trail) |
| Authority plane | `concurrency/`, `gateway/runtime/go_capacity_client.py`, `gateway/runtime/go_operator_client.py`, `gateway/runtime/capacity_registry.py`, `gateway/runtime/capacity_overrides.py`, `gateway/runtime/concurrency_mirror.py`, `gateway/runtime/operator_broker.py`, `gateway/runtime/go_liability_journal.py` | Upstream reservation authority (Go sidecar), the worker and operator clients, the client registry, the override store, the shadow mirror, the policy broker, and the liability journal |

## The authority plane

Locus can run its own admission decisions in Python, or delegate upstream
reservation to a separate Go authority process (the sidecar). The two are
one contract with two implementations, not two systems.

    gateway runtime (worker role)
            |  capacity requests over the local socket
            v
      Go sidecar (concurrency/)  -- one authority, one epoch, one ledger
            ^
            |  operator role: policy publication, drain, recovery
      operator broker (gateway/runtime/operator_broker.py)
            ^
            |  constrained publication requests only
      the serving gateway (worker role)

- **The seam.** `gateway/runtime/capacity_authority.py` defines the
  `CapacityAuthority` interface the request path talks to. The Python
  implementation is the in-process admission controller; the Go
  implementation (`gateway/runtime/go_capacity_client.py`, with the
  operator role in `gateway/runtime/go_operator_client.py`) talks to the
  sidecar. The request path never names either.
- **The wire contract.** `concurrency/protocol_manifest.json` records the
  protocol both sides speak. `concurrency/protocol_manifest_test.go` asserts
  the sidecar against it; `verify/check_protocol_conformance.py` asserts the
  Python owner (`gateway/runtime/go_protocol.py`) against it. A name that is
  not in the manifest is not on the wire.
- **Two roles, two identities.** The worker role (acquire, preview,
  release, renew, observe, wait) and the operator role (publish policy,
  drain, reconcile, claim recovery) are separate connections with separate
  identities. The serving process can never become the operator: a policy
  publication is submitted as a constrained, audited request to the broker,
  which runs under the operator account and is the only caller allowed to
  install capacity policy.
- **The shadow mirror.** `gateway/runtime/concurrency_mirror.py` sends the
  pinned identity to `PreviewAcquire` and validates the returned decision,
  authority epoch, and policy revision. Preview transport success is tracked
  separately from parity: incomparable state never becomes a match, and
  process-bound before/after counter snapshots qualify a bounded window.
  Mirror failures never gate or change the Python admission verdict.
- **Liability.** When a worker dies with reservations outstanding, the
  liability journal (`gateway/runtime/go_liability_journal.py`) keeps them
  visible and transferable, and the operator authorizes the rebind. An
  uncertain attempt is never released as if no spending occurred.

Activation safety for this plane is recorded in `TASK-LEDGER.md`, with
the provisioning and gate scripts in `ops/` (`provision_stage2_authority.sh`,
`check_go_service_identities.py`). The state owners are listed in
[Runtime ownership](runtime-ownership.md).

Binding invariants (one pinned generation and one bound target per
request; admission acquired atomically and released exactly once; no
replay after visible output or uncertain execution; reported vs.
estimated usage kept distinct; operational views that never expose
prompts or secrets) are stated in `gateway/AGENTS.md` and are not
restated here.

## What Locus is not

- Not an inference engine: it never invents a substitute model.
- Not a multi-machine coordinator: admission is machine-wide only.
- Not a batching proxy: interactive streams are not delayed for
  microbatching (see README, Limitations).

Deeper detail: [Runtime ownership](runtime-ownership.md),
[Integration interface](integration-interface.md),
[Admission backpressure](admission-backpressure.md).
