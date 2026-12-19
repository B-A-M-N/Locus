# Credential decoupling and cache-affinity routing

This document describes what Locus already provided, what this feature
branch added, how to configure it, and what remains unverified. It is the
architecture assessment for Phases 1-6 of the credential-decoupling spec.
All behavioral claims below are proven by `test_cache_affinity.py` (synthetic,
in-process) and by the existing security/client-key suites. Live-provider
cache-hit improvement is NOT claimed here.

## 1. Architecture assessment: reused vs. new

### Already present (reused, not rebuilt)

| Capability | Where | Notes |
| --- | --- | --- |
| Client-facing Locus keys | `gateway/credentials/client_api_keys.py` (verifier-only store, `locus_<id>_<secret>`) | No plaintext persistence; rotation/revocation independent of upstream keys. |
| Unified + provider-scoped access | Client permissions (`provider:`/`account:`/`model:` grants) + environment scope, enforced by `authorize_scope` and the router | A unified key is one principal with grants covering N providers; a scoped key is one principal with a single-provider grant family. No new auth system was built. |
| Shared (multi-application) keys | `applications` field on `ClientAPIKey` | One secret, one shared principal/quota; explicitly NOT per-application attribution. |
| Upstream secret management | `gateway/credentials/resolution.py`, `manager.py` (exact `(provider, account)` selection, leases, fail-closed) | Secrets materialize only inside the gateway process; never derived from client keys; never forwarded from caller headers. |
| Outbound header hygiene | `gateway/security/headers.py` (deny-by-default + `x-session-id` exclusion) | Locus keys are always stripped upstream; managed secrets injected per scheme. |
| Request lifecycle | `gateway/runtime/coordinator*.py`, `proxy_request.py`, `http_request_setup.py` | Authorization → routing → admission → credential binding → dispatch. Affinity was woven into these existing stages. |
| Cache telemetry | `gateway/usage.py` (`normalize_cache_telemetry`, HIT/MISS/UNKNOWN) used by all provider adapters | Provider-reported counters only; absent counter is UNKNOWN, never MISS. |

### New in this branch (smallest reliable implementation)

| Change | Files |
| --- | --- |
| Protected session derivation + bounded TTL affinity store | `gateway/router/affinity.py` (new) |
| Router affinity preference + `affinity_action`/`affinity_detail` | `gateway/router/resolver.py`, `gateway/router/execution.py` |
| Coordinator lookup and terminal publication, immutable plan candidate + affinity outcome | `gateway/runtime/context.py`, `coordinator_credentials.py`, `coordinator_terminal.py`, `coordinator_preparation.py`, `proxy_request.py`, `handler_proxy.py` |
| OpenRouter session mapping (body + header) | `gateway/runtime/http_request_setup.py`, `http_execution_preparation.py`, `gateway/providers/openrouter.py` |
| Observability | `gateway/observability/logentry.py`, `gateway/runtime/http_attempt_record.py` |
| Tests | `test_cache_affinity.py` (28 tests) |
| Benchmark | `benchmarks/benchmark_cache_affinity.py` (synthetic, ~4 us/op) |

## 2. Security boundaries and where secrets materialize

- Clients authenticate with a Locus key (or cooperative label in
  cooperative mode — labels confer no security boundary).
- The gateway verifies the Locus key against the verifier store, resolves
  the authenticated principal, checks provider/account/model scope BEFORE
  dispatch, then selects the exact managed upstream secret for the bound
  `(provider, account)`.
- Upstream secrets exist only as process memory in the gateway (lease
  `reveal()`) during dispatch. A client never receives them; the outbound
  header builder injects them under the adapter's scheme and strips any
  client-supplied credential headers.
- Protected routes (`MANAGED_ONLY_ENVIRONMENTS`, managed token) never
  fall back to forwarding the Locus credential upstream.
- Gripline comparison: Gripline terminates the external credential and
  issues a short-lived signed internal assertion to a private backend,
  so possession of the stolen secret is not backend identity. Locus does
  NOT do this — it resolves secrets in-process. That is sufficient while
  the gateway process is the trust boundary (the documented threat model).
  A separate credential/egress broker (Phase 6) was therefore NOT built:
  it would only pay off under a complete-gateway-compromise threat model
  that this design explicitly does not claim to defend against, at the
  cost of a second streaming lifecycle. See section 7.

## 3. Configuration

All new settings use the canonical `LOCUS_*` prefix. Affinity is opt-in
and disabled by default, so the qualified release behaves byte-identically
until enabled.

| Variable | Default | Meaning |
| --- | --- | --- |
| `LOCUS_CACHE_AFFINITY_ENABLED` | `0` (off) | `1` enables the router preference. |
| `LOCUS_CACHE_AFFINITY_TTL_S` | `600` (finite values bounded 1..86400) | Entry expiry. Malformed or non-finite values use 600s; finite out-of-range values clamp to the bound. 600s matches OpenRouter's observed sticky window. |
| `LOCUS_CACHE_AFFINITY_MAX_ENTRIES` | `2048` (bounded 1..100000) | Store capacity; oldest-expiry evicted first. |

OpenRouter session mapping itself needs no flag: it only activates when a
session id is actually supplied (body `session_id` takes precedence over
`x-session-id`, per OpenRouter docs). With no session supplied, payloads
and headers are untouched.

### Migration

1. Enable nothing — existing clients and keys keep working.
2. Set `LOCUS_CACHE_AFFINITY_ENABLED=1` once observations show repeated
   multi-turn traffic to the same OpenRouter model.
3. For provider-scoped keys, no migration: existing permission grants
   already express scope. Issue narrower keys via the existing dashboard /
   control endpoints.
4. No upstream key rotation is needed when client keys change, and vice
   versa.

## 4. Cache compatibility matrix

Rows distinguish provider-documented behavior (verified against live
OpenRouter docs on 2026-11-05) from Locus implementation status.

| Provider | Documented cache mechanism | Session / stickiness contract | Locus handling (this branch) |
| --- | --- | --- | --- |
| OpenRouter | Provider-side prompt caching; usage via `prompt_tokens_details.cached_tokens` / `cache_write_tokens`; sticky routing to the cache-winning provider | `session_id` (body, precedence) or `x-session-id` header (<=256 chars); fallback to `prompt_cache_key`; 10-min inactivity window; per-account+model+conversation granularity | Derived principal-bound `session_id` in body + `x-session-id` header; router preference as second layer |
| Anthropic | Explicit `cache_control` breakpoints (`cache_read_input_tokens`, `cache_creation_input_tokens`, TTL buckets) | Cache keys: prompt prefix, model, account/workspace; breakpoints travel in the payload | Payloads pass through unmutated (`cache_control` preserved); no session header (not a provider contract); HIT/MISS/UNKNOWN from counters |
| OpenAI-compatible | Automatic prefix caching; `prompt_tokens_details.cached_tokens` | Prefix + model + endpoint + account; `prompt_cache_key` optional | Payload preserved (including `prompt_cache_key` when sent); counters normalized; no session injection (no contract) |
| FreeInference | Downstream-specific model/cache behavior (not publicly specified) | Unknown — treated as prefix-cache dependent | Payload preserved; cache evidence reported; NO affinity assumption made; live behavior unverified |

Shared rules: never share KV state across providers/accounts; invalidation
on model/account change comes from the scope-bound key, not from a TTL.

## 5. What "preservation" means here

Local tests prove preservation of cache-relevant semantics: cache-control
breakpoints, `prompt_cache_key`, prompt prefix bytes, and session metadata
survive Locus translation. Only a validated completed execution with
successful downstream delivery teaches a new session preference. Operator
preferred-target ordering outranks affinity; affinity ranks before cost among
remaining eligible candidates. The resolver still rechecks authorization,
compatibility, and health for every candidate.
They do NOT prove a live cache-hit improvement — that requires separately
authorized live-provider measurement (see section 6).

## 6. Remaining limitations and unverified live behavior

- Live-provider cache hits: UNVERIFIED. No live traffic was sent; claims
  require an authorized canary measuring HIT% with and without affinity.
- Batch jobs: affinity lookup/remember is wired for the synchronous proxy
  path only; batch submissions do not yet carry session affinity (their
  session ids still flow into logs only).
- Verbatim (passthrough) OpenRouter calls: only the `x-session-id` header
  carries affinity; the body is forwarded byte-identical by design, so a
  body-supplied `session_id` on a verbatim call keeps its raw value.
  Documented limitation, not a silent behavior change.
- Auto Router / Pareto Router model stickiness (OpenRouter-side) is
  best-effort and ignores the hint when the remembered model leaves the
  candidate set — Locus records `not_applied` rather than substituting.
- Failed, cancelled, rejected, incomplete, and uncertain requests do not
  establish a successful-session preference.
- Multi-process deployments: affinity is per-process; no cross-process
  sharing (no distributed coordinator — the architecture does not require
  one for this feature).
- Session ids outside printable ASCII (33-126) or longer than 256 chars
  are treated as "no session" and never forwarded.

## 7. Credential isolation review (Phase 6)

Assessment: the existing in-process boundary is sufficient for this
feature. Rationale: (1) all Phase 2 guarantees (containment, no
cross-provider substitution, pre-dispatch scope checks, independent
rotation/revocation) are already enforced by the credential manager +
header hygiene; (2) a broker would preserve the same streaming/retry
lifecycle only by re-implementing it across a process boundary, adding
failure modes (cancellation propagation, UNKNOWN handling, lease
accounting) without closing a demonstrated gap under the current threat
model; (3) Gripline's assertion model answers a different threat (stolen
backend identity against a private backend that must verify assertions) —
Locus has no such private backend, so the analogy does not transfer.

Recommendation: NO new broker. Revisit only if a requirement emerges to
survive full gateway-process compromise, in which case propose the broker
as an independent change with its own threat model and qualification lab.

## 8. Verification evidence (synthetic)

- New: `test_cache_affinity.py` — 28 passed.
- Focused suites: `test_client_api_keys*.py` (stored separately),
  `test_gateway_models_router.py`, `test_cache_states*.py` — passed.
- Impact groups: `routing` (25 failed / 404 passed — IDENTICAL counts on
  base commit, pre-existing worktree-location artifact in stub-runaway
  tests), `security` (359 passed), `coordinator` (25 failed / 163 passed —
  same pre-existing stub artifact; core coordinator tests pass).
- Benchmark (synthetic): ~4 us/op added per request.
- No production deployment, service restart, credential rotation, or
  live-provider traffic was performed.
