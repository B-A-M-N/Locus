# Locus integration interface

This document records the Locus side of the cross-project integration
boundary, so a client owner (Metis, Muse, or another authorized local
client) knows exactly what Locus offers and what it does not. It describes
behavior that already exists in this tree; it does not introduce a new
interface.

Locus owns the local inference request path: it authorizes the caller,
binds one runtime generation and one destination, acquires bounded
admission, dispatches and supervises provider attempts, delivers a
correctly terminated response, and settles accounting and evidence.
Locus does not own provider inference, worker spawning, remote PTY
control, safety decisions, or tunnel management. Those belong to their own
repositories.

## Responsibility boundary

| Component | Owns |
| --- | --- |
| Locus | Gateway request authorization, inference routing, bounded admission, stream delivery, provider credential selection, usage and failure accounting |
| Metis | Session management, user/operator interaction, PTYs, orchestration |
| Jeverb | Tool/hook verification, safety decisions, durable evidence |
| Ocliv | Authenticated external transport and publication |

A cross-project contract change belongs to the repository that owns the
changed side. Locus does not modify Metis, Ocliv, or Jeverb.

## 1. Supported request paths

| Path | Dialect |
| --- | --- |
| `POST /v1/chat/completions` | OpenAI-compatible chat completions |
| `POST /v1/responses` | OpenAI-compatible Responses |
| `POST /responses` | Muse's origin-path Responses form, canonicalized at the edge to `/v1/responses` |
| `POST /v1/messages` | Anthropic-compatible messages |
| `GET /v1/models` | Model discovery for the primary environment |

The `/responses` canonicalization happens at the edge (`handler_request.py`),
so every existing authorization, model routing, session, accounting, and
receipt stage stays shared with the `/v1` surface.

The gateway binds loopback only. `gateway/config_validation.py` rejects any
bind outside `127.0.0.1`, `::1`, and `localhost` before the listener opens,
so a non-loopback deployment requires an explicitly authenticated
deployment rather than a configuration value alone.

## 2. How a client obtains and supplies its gateway credential

Gateway caller credentials are separate from any upstream provider key, and
separate from the operator status credential.

- Identity mode is selected by `LOCUS_CLIENT_IDENTITY_MODE`.
- `authenticated` mode: the client sends `X-Locus-Gateway-Credential` holding a
  secret from `LOCUS_CLIENT_CREDENTIALS`. A missing or invalid credential is
  rejected with 401 before the request body is read.
- `cooperative` mode (the default): the client sends the `X-Locus-Local-Client`
  label. The label is self-declared, separates fairness buckets only, and is
  consumed locally and stripped before the upstream request. It is not
  authentication and grants no enforceable quota or priority.

The gateway issues no caller credential to a client on request. There are
two ways an operator supplies one:

- Configure `LOCUS_CLIENT_CREDENTIALS` directly with `name:secret` pairs and
  convey the secret to the client out of band.
- Let the bundled launcher create the local compatibility credential. When
  `LOCUS_CLIENT_CREDENTIALS` is unset, `ops/launch_locus.py` generates a
  secret, exports it as the `local` credential, and writes it to
  `client_secret` in the launcher's state directory with mode 0600. The
  operator reads that file and conveys the secret to the client.

Either way the client must present the secret itself; the gateway never
returns it over the request path.

`LOCUS_STATUS_API_KEY` is a third, separate credential: it authorizes the
status endpoint and the operator control socket, and client credentials
cannot read status diagnostics.

## 3. Environment, provider, account, and model binding

Five identities stay distinct and are never collapsed:

- **environment** — selected only by the local path prefix, never by a
  request header or body, so a client cannot relabel a request into another
  environment. Each environment owns its own admission controller.
- **provider** — the service implementation, owned by the environment.
- **account** — the environment that owns the upstream credential and the
  rate-limit budget.
- **credential** — a reference to one upstream key generation, never a
  secret value.
- **model** — the upstream model id, reached through the alias table and
  model registry.

An explicit model request is never silently substituted. The router resolves
the requested model; a model the router does not resolve fails loudly rather
than being swapped for another. Fallback only reaches a target the operator
explicitly permitted or a model in the same declared equivalent group.

The route that a model resolves to is a property of the operator's
configuration, not of the client. A client must discover the configured
catalog from `GET /v1/models` rather than assume a particular model id is
routable.

## 4. Worker identity and session attribution

A worker's identity comes from the gateway credential it presents, not from
anything the worker declares about itself.

- Under `authenticated` mode the authenticated principal is the configured
  credential name. Per-client permission and quota grants are keyed to that
  principal and are stable across requests.
- `X-Locus-Local-Session` is a request-correlation label, not an identity.
- Under `cooperative` mode a label can be changed by the caller per request,
  so it cannot enforce a security boundary, a quota, or privilege.

Locus therefore attributes a worker's traffic to a stable principal only
when the caller presents a credential. Self-declared labels are recorded as
labels.

## 5. Streaming, terminal evidence, cancellation, and uncertain outcomes

SSE framing is preserved across reads. A stream ends on its provider's
terminal evidence: the OpenAI `[DONE]` marker, the Anthropic `message_stop`
event, or the Responses `response.completed` event. A stream that ends
without terminal evidence is incomplete, never a successful completion, and
is recorded as such.

A metadata-only SSE stream — one carrying only comments and the reserved
metadata fields `event`, `id`, and `retry` — carries no inference output and
is therefore incomplete. A body with no SSE framing completes on a clean
EOF. The two are never confused.

Cancellation propagates: a client disconnect cancels the upstream attempt,
releases admission and the credential lease, and settles the request exactly
once. An interrupted or ambiguous upstream attempt is recorded as uncertain.
An operation whose side effects or completion status are unknown is not
retried, and is not reported as a success.

## 6. Status and readiness semantics

- `/__locus_gateway_liveness` reports process liveness and is independent of
  provider health.
- `/__locus_gateway_readiness` reports serving readiness, including the
  admission state. A drain, a shutdown, an unavailable admission snapshot, an
  incomplete publication, or a credential-health block makes readiness
  false.
- `/__locus_gateway_status` is authenticated. An unauthenticated GET returns
  401; the status body is not a public integration probe.

Readiness names the actual dispatchable routes by environment identity.
Numeric route names mean a projection defect, not a route.

## 7. Capacity and quota ownership

Locus owns the admission budget and its ceilings. One gateway-wide budget
is shared across environments in a multi-route generation. A reservation
takes every applicable level or none of them: gateway-wide, provider,
client, account, selected credential, then model/route. The gateway-wide and
client levels are enforced; provider and account levels are enforced when
configured and otherwise tracked; the selected credential has an enforced
limit, shared by its rotated versions; the per-model ceiling is enforced by
the owning admission controller. A failed level rolls back the levels
already taken, so no slot is left dangling.

Each model has its own adaptive limit, starting low and growing one slot at
a time toward the model ceiling. 429s, 5xx responses, provider-route
exhaustion, and sustained token-normalized latency pressure contract that
model's limit. Recovery is bounded and incremental: a limit grows again only
after the measured per-token latency signal returns to healthy, and it never
exceeds the configured ceiling. The gateway does not hide a degraded
provider by globally restricting concurrency.

Independent provider limits are configured per provider. The gateway refuses
enforced multi-process accounting rather than claiming a shared reservation
authority it does not provide.

## Unverified assumptions

The following claims are not supported by this tree and are recorded here
so they are not mistaken for verified interface facts.

- Setting `OPENAI_BASE_URL` alone does not prove that a client uses Locus
  for a given route. It proves a base URL was set.
- A model id appearing in a client's own configuration is not evidence of a
  configured Locus target. The routable catalog comes from
  `GET /v1/models`.
- **Claude Sonnet 4.5 is not a configured Locus target in this deployment.**
  The Anthropic-compatible surface is present at `/anthropic` (base path
  `http://127.0.0.1:18769/anthropic`) and serves the Anthropic dialect, but
  the model catalog it returns is the same one the primary environment
  serves. As observed against the running gateway, `GET /v1/models` and
  `GET /anthropic/v1/models` both return the same 10 models
  (`glm-5.1`, `glm-5.2`, `glm-5.3`, `glm-5.3-flash`, `kimi-k2.7-code`,
  `kimi-k2.7-code-highspeed`, `qwen3.6-35b`, `deepseek-v4-flash`,
  `minimax-m3.1-flash`, `bge-m3`), and none of them is a Claude model.
  `claude-sonnet-4-5` and `claude-sonnet-4-5-20250929` are both absent.
  A request naming an unconfigured model fails loudly: the router raises
  `UnknownRequestModelError`, which `gateway/router/execution.py` maps to
  HTTP 404 `model_not_routed`. It is never silently replaced by a
  catalogued model.
  Consequently, a client configured with a Claude model id against Locus
  will get a 404, not a different model. Exposing a Claude target requires
  an operator to configure a provider that actually serves it; Locus does
  not synthesize one.
- An unauthenticated status GET cannot prove dashboard integration; the
  status API returns 401 without the operator credential.
- A successful HTTP response without valid terminal evidence is not a
  completed inference.
- An inbound message is not proof that a remote party can execute
  orchestration commands.
- An external route does not require any particular tunnel product.

## Verification of this interface

The behaviors above are covered by the repository's own tests. The identity,
permission, and quota boundaries are covered by `test_security_principal.py`,
`test_security_integration.py`, `test_client_identity_labels.py`, and
`test_credential_isolation_startup.py`. The streaming and terminal-evidence
boundaries are covered by `test_sse_metadata_only_fields.py`,
`test_conv_c_streaming.py`, `test_conv_e_textfree_terminal.py`, and the
`http_delivery` and `precommit` impact groups. The capacity boundaries are
covered by `test_adaptive_governor_recovery.py`,
`test_governor_typed_latency.py`, and the `admission` impact group.

Live-provider behavior is not established by these tests.
