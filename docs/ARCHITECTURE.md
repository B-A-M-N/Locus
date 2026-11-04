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
