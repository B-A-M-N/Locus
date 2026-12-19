# Locus — Local Provider-Aware Inference Gateway

A localhost HTTP gateway that gives compatible clients one coordinated path
to configured model, provider, account, and credential routes. Locus owns
admission, request lifecycle, safe retries, and usage evidence; providers own
inference. FreeInference is the primary deployment target, with other
OpenAI/Anthropic-compatible providers available through explicit adapters and
route configuration.

Current release status, qualification evidence, and the operator activation
boundary are recorded in `docs/production-convergence-report.md`.

## Documentation map

- [Architecture](docs/ARCHITECTURE.md) — components, ownership, and request flow
- [Getting started](docs/GETTING_STARTED.md) — clean-checkout setup and first run
- [Configuration](docs/CONFIGURATION.md) — where settings live and how to verify them
- [Usage](docs/USAGE.md) — operator CLI, API dialects, and worked examples
- [Development](docs/DEVELOPMENT.md) — local workflow, impact groups, and debugging
- [Testing](docs/TESTING.md) — suites, qualification, and what a pass proves
- [Limitations](docs/LIMITATIONS.md) — known constraints and unsupported scenarios
- [Troubleshooting](docs/TROUBLESHOOTING.md) — common failures and remedies
- [Full index](docs/README.md) — every document in the repository, current and historical

The configuration table in [Configuration](#configuration) below is the
canonical reference for `LOCUS_*` settings and their defaults; the docs
above link to it instead of copying it, so there is one source of truth.

## Submission summary

Locus is the production control plane for a local AI engineering stack: it
coordinates many coding agents on one machine, isolates provider credentials
and quotas, protects fragile upstream inference behind bounded admission, and
records content-free evidence for every settled request. It is built to be
reviewed: every behavior is pinned by tests, every release is qualified on
the exact commit that ships, and the dashboard shows live capacity and
history without exposing prompts or credentials.

What judges can run in minutes:

```bash
# 1. Install (isolated venv, standard-library-only core)
python3 -m venv ~/.local/share/locus/venv
~/.local/share/locus/venv/bin/python -m pip install /path/to/Locus
export PATH="$HOME/.local/share/locus/venv/bin:$PATH"

# 2. Full test suite (evidence, not a claim)
PYTHONDONTWRITEBYTECODE=1 python3 -m pytest -q -p no:cacheprovider

# 3. Start locally and observe
locus start
locus status
locus dashboard   # open the existing managed UI
locus stop
```

The qualification harness is deterministic and reproducible:

```bash
python3 ops/qualify.py --profile candidate --no-reuse
python3 ops/qualify.py --profile endurance --endurance-check mixed-provider-soak --endurance-check cancellation --endurance-check resource-leak --no-reuse
python3 ops/probe_isolated_readiness.py --release-root ~/.local/share/locus/releases/<release-id>
```

## Meta technology usage

Locus ships TWO distinct Meta provider identities. They are different hosts
with different API surfaces, so a route binds one of them:

- **`Meta` adapter** (`gateway/providers/meta.py`, provider id `meta`) —
  Meta's hosted **Llama API** chat-completions surface, base URL
  `https://api.llama.com/v1` with bearer auth. It is a first-class adapter,
  not a special case: it inherits the shared `OpenAICompatibleAdapter`
  stream/error/usage parsing, declares its own terminal-event vocabulary,
  and registers under `meta` with its own provider identity so health,
  limits, and accounting stay separate from every other route.
- **`meta_model_api` adapter** (`gateway/providers/meta_model_api.py`,
  provider id `meta_model_api`) — Meta's **Model API** Responses surface
  (`https://api.meta.ai`), an OpenAI Responses-compatible API with native
  reasoning support. It is a separate provider identity, not a second name
  for the Llama API route, and it is also distinct from the Muse Code
  subscription backend.

The installed launcher's `meta` route binds `meta_model_api`
(`meta=meta_model_api`, upstream `https://api.meta.ai/v1`). A deployment
that serves the hosted Llama API binds the `meta` adapter to a route whose
upstream is `https://api.llama.com/v1` instead. Bind the route to the
adapter whose upstream and API surface the deployment actually serves.

- **Substantive contribution:** Meta is not a token passthrough. Requests
  bound to the Meta environment flow through the same admission, retry,
  circuit-breaker, and usage-evidence owners as every other route, so a
  Meta outage degrades one route instead of every client, and Meta usage is
  recorded with the same reported-vs-estimated provenance discipline.
- **Routing evidence:** `tests` cover Meta URL composition, bearer auth,
  capability refusal, error classification, and streamed text/tool/usage —
  see `test_gateway_providers_meta.py`; the Model API identity is covered by
  `test_gateway_meta_model_api.py`.

## Integrated architecture

Locus is the local inference gateway and control plane. It owns request
admission, provider routing, credential selection, stream delivery, usage and
failure accounting, and operational status. Providers own inference. Locus is
deliberately not a model selector or an autonomous orchestration agent.

```text
 coding agents (Claude Code, Codex, OpenCode, Hermes, ...)
        |  OpenAI / Anthropic / Responses dialects
        v
      Locus  -- admission (shared budgets, per-client fairness,
        |      per-model pacing, 429/5xx + latency + circuit policy)
        |      routing to provider/account/model targets
        |      credential isolation (one key per provider/account)
        |      stream delivery + terminal-outcome evidence
        v
   provider adapters (FreeInference, Anthropic, OpenRouter, Meta,
   NVIDIA NIM, Gemini, Bedrock, Groq, Cerebras, 20+ hosted adapters)
        |
        v
      providers (inference)
```

Related components in the same stack (separate repositories): the operator
dashboard ships inside this repository (`gateway/dashboard*.py`, served on
`127.0.0.1:18800`); the runaway guard is a pinned sibling project
(`runaway_guard`, version + commit pinned, byte-reproducible wheel). There is
no umbrella repository to link yet — when one exists, it will be linked here
alongside per-component deep links.

## Demonstrated vs experimental

**Demonstrated (tested and qualified on the shipped commit):**

- Shared admission with per-client fairness, per-model pacing, 429/5xx
  circuit-breaking, gateway-owned bounded retries, and UNCERTAIN instead of
  replay for ambiguous outcomes.
- OpenAI-compatible, Anthropic Messages, and Responses dialects; SSE
  streaming with text/tool/reasoning/usage and `[DONE]`; in-stream errors
  never count as terminal.
- 21 hosted OpenAI-compatible aggregator adapters (OpenCode Zen/Go, Kilo,
  Cline, Gemini, Bedrock, Groq, Cerebras, and more) plus Meta, OpenRouter,
  NVIDIA NIM, and Anthropic — each with URL/auth/error/stream/usage tests.
- Gateway-managed batch execution dispatched through admission control
  (select route → execute → recorded results), with cross-provider
  authorization tests and restart reconciliation to UNCERTAIN.
- Operations dashboard with live SSE, polling fallback, telemetry that only
  reports current when the index has actually caught up, and honest
  PENDING/UNCERTAIN labels.
- Full candidate qualification + endurance (mixed-provider soak,
  cancellation, resource-leak) on the exact shipped commit; staged immutable
  release with isolated-readiness probe.

**Experimental / incomplete (documented as such, never claimed as
production):**

- Batch budget enforcement is operational for native batch execution under
  `LOCUS_BUDGET_MODE=enforce` with durable accounting storage.
- Native provider batch delegation fails closed where the provider does not
  declare native batch support.
- Connection reuse is opt-in and disabled by default.
- Telemetry retention is an explicit host log-rotation policy; there is no
  built-in retention pruner.

## Architecture

```
Claude Code ──┐                 ┌──→ FreeInference
Codex ────────┤──→ Locus ──────┼──→ configured provider routes
OpenCode ─────┘                 └──→ Jev / OpenRouter route
```

## What it does

- **Global admission control** — shared inflight budget across all clients
- **Per-model scheduling** — starts each model at one in-flight request and
  grows only after stable upstream signals
- **429 backoff** — model-specific when declared, otherwise scoped to the
  known provider/account. An unverified identity or a full scoped deadline
  table fails closed controller-wide; status identifies table exhaustion.
- **5xx circuit-breaking** — degrades gracefully on upstream failures
- **Per-client fairness** — no single client can starve others
- **Priority queueing** — primary inference > required > optional/background
- **Gateway-owned retries** — bounded retries only when execution evidence
  proves the prior attempt was not sent or did not execute
- **Retry de-prioritization** — retries yield to fresh interactive work
- **Paced recovery** — additive increase, no thundering herd
- **Rate-limit diagnostics** — preserve upstream status and safe provider IDs,
  classify cooldown versus capacity, and fail fast when cooldown exceeds budget
- **Token diagnostics** — separate wire bytes, usage-calibrated input estimates,
  and conservative admission cost; repeated large requests use keyed fingerprints
- **Operational views** — authenticated status plus opt-in readiness and
  provider, route, request, and accounting projections

## Supported API dialects

| Endpoint | Client |
|----------|--------|
| `POST /v1/chat/completions` | OpenAI-compatible |
| `POST /v1/messages` | Anthropic-compatible (Claude Code) |
| `POST /v1/responses` | Codex Responses API |
| `GET /v1/models` | Model discovery |
| `GET /jev/v1/models` | OpenRouter model discovery |
| `POST /jev/api/alpha/decisions` | Typed Jev Decisions (routes to OpenRouter's Decisions API) |

The Jev route accepts the typed Jev request schema and forwards to
`/api/alpha/decisions` using the OpenRouter adapter. Configure the `jev`
environment with provider `openrouter`; its managed OpenRouter credential is
scoped to `LOCUS_JEV_API_KEY`. Gateway client identity is separate from that
upstream credential.

## Requirements

- Python 3.9 or newer (`requires-python = ">=3.9"` in `pyproject.toml`). The
  gateway core imports only the Python standard library, so no third-party
  package is needed to run it.
- A POSIX-like local machine. Locus binds to loopback (`127.0.0.1`) by
  default and uses a Unix control socket for operator commands.
- Optional, only if you use them: `cryptography` and `keyring` for
  encrypted-at-rest credentials (`pip install '.[credentials]'`), `tomli` on
  Python below 3.11 for TOML config files (`pip install '.[toml]'`), and
  `pytest` for the test suite (`pip install '.[dev]'`).
- An upstream provider account and key for live inference. Setup, status,
  and the test suite all run without one; actual completions do not.

## Quick start

Install Locus for the current user in an isolated virtual environment. Replace
`/path/to/Locus` with this checkout or an unpacked source release. Add the
venv's `bin` directory to your `PATH` to use the short `locus` commands below;
otherwise call `~/.local/share/locus/venv/bin/locus` directly.

```bash
python3 -m venv ~/.local/share/locus/venv
~/.local/share/locus/venv/bin/python -m pip install /path/to/Locus
export PATH="$HOME/.local/share/locus/venv/bin:$PATH"
```

```bash
# Start the gateway in this terminal (Ctrl+C stops it)
locus start

# See whether it is running and what is busy
locus status

# Open the existing local dashboard
locus dashboard

# Pause new requests, then allow them again
locus pause
locus resume

# Gracefully stop the gateway
locus stop
```

Use `locus start --port 18770` to override the listen port. Existing launch
flags still work (`locus --port 18770`), and `locus help` lists the everyday
commands. Route controls are available as `locus route pause jev` and
`locus route resume jev`. Operator commands use the gateway's existing
authenticated local control socket; they do not start a second service.
`locus status` reports process presence, global admission state, and route
provider health separately. When admission is paused, the status also shows
the pause provenance (origin, reason, when the pause began, and the release
it applies to), so a paused deployment can be attributed — a protected
`LOCUS_START_PAUSED=1` start, an operator pause, or deployment-recovery
rollback protection. A pause applies to the current gateway process
and survives runtime publication, but resets on process restart unless the
service starts with `LOCUS_START_PAUSED=1`. `locus start` is foreground and
`locus stop` shuts down the connected process; neither command manages
systemd units.
For a shadow qualification window, capture a content-free counter baseline
with `locus status --capture-shadow-baseline /tmp/locus-shadow-baseline.json`,
run the synthetic workload, then inspect `locus status --shadow-baseline
/tmp/locus-shadow-baseline.json --json`. The authenticated status response
reports preview integration and decision parity separately; the baseline file
is created with mode `0600` and is never overwritten.
`locus doctor` summarizes authenticated status and managed-credential snapshots
with PASS, FAIL, UNKNOWN, and NOT_CONFIGURED checks. It is read-only; provider
inference is never used as a health probe. OpenCode Go and Zen credential
configuration is reported separately by account; an active managed credential
does not qualify endpoint usability. Missing broker or ledger evidence remains
UNKNOWN, and an unset or invalid Go operator identity mode is a configuration
failure rather than permission for direct publication. Ledger health comes
from the accounting storage owner: an in-memory
ledger is NOT_CONFIGURED, while SQLite reports a bounded WAL, full-sync, and
readability probe. This does not verify storage hardware or scan ledger rows.
Its exit codes are 0 for PASS, 1 for FAIL, and 2 when evidence is incomplete.
Use `locus config validate --config PATH` to parse a TOML file with startup's
environment precedence and run the shared gateway validator. It does not
start services, open key storage, or prove runtime dependencies are available.
`locus stop --grace N` accepts 0–3600 seconds (default 30) and waits through
the requested drain period plus a bounded receipt allowance. If its receipt is
lost, inspect the process before issuing another stop.
`locus deployment history` shows saved deployment operations, state
transitions, and release IDs without printing unit commands or configuration details. Use
`--journal PATH` to inspect a specific transaction record.
Adaptive capacity can be frozen during an investigation with
`locus capacity freeze` and resumed with `locus capacity unfreeze`. A bounded
target override uses `locus capacity override --target-key
provider:account:environment:model:endpoint --model MODEL --limit N
--ttl-seconds SECONDS --reason NOTE`; limits are capped by configured model,
provider, and gateway ceilings, expire automatically within one hour, and are
recorded in the bounded controller audit and durable operational audit. Each
change is scoped to the runtime generation reported by `locus status`; freezes
and still-valid overrides transfer to a replacement generation. A target
override is rejected when its model admission scope is shared by multiple
targets. `locus capacity clear` removes one override early. These controls do
not bypass route circuits, rate-limit deadlines, or shared admission budgets.
`locus capacity inspect` reports, per provider target, the configured,
qualified, learned and effective concurrency limits, the adjustment reason and
the recovery state. It is read-only: it changes nothing, and `--json` prints
the whole report.
Set `LOCUS_START_PAUSED=1` when launching a service that must not accept
requests until its operator has checked startup evidence. The existing
`locus resume` control opens admission after that check. Deployment
activation is tracked as a forward-only transaction
(`ops/deployment_recovery.py`): the candidate's paused start is verified,
activation is authorized against the approved release manifest, and
serving is verified against fresh live evidence before the deployment is
closed; see `ops/PRODUCTION_ACTIVATION_RUNBOOK.md`.
An abandoned compatibility-format checkpoint may be marked superseded only
before candidate start or activation authorization, through
`ops/deployment_recovery.py reconcile-legacy`. The command requires the
original journal hash and stage, content-free evidence of the current serving
release and route set, inspected candidate overrides, independently
recoverable rollback material, and an explicit operator approval reference.
It archives the original bytes before writing the terminal disposition;
ambiguous or changed state remains blocked. Typed journals use their separate
`reconcile_superseded_transaction()` path.
The readiness probe (`ops/probe_production_state.py`) attributes a
planned drain as `deployment_activation_pending` separately from provider
failure and source drift, and writes a durable alert when a pending
activation exceeds its window (`LOCUS_ACTIVATION_WINDOW_SECONDS`, default
1800); an intentional drain still exits non-zero.

## Configuration

All settings use the canonical `LOCUS_*` environment prefix. Existing `FI_GW_*` and `FI_GATEWAY_*` names remain supported as deprecated aliases; when both are set, `LOCUS_*` wins.

| Variable | Default | Description |
|----------|---------|-------------|
| `LOCUS_PORT` | 18769 | Listen port |
| `LOCUS_BIND` | 127.0.0.1 | Bind address (loopback only) |
| `LOCUS_TRUSTED_PROXY_CIDRS` | (empty) | Optional comma-separated trusted ingress networks for X-Forwarded-For attribution; empty means forwarding headers are ignored. Does not change the local-only bind default. |
| `LOCUS_UPSTREAM` | https://freeinference.org | FreeInference base URL |
| `LOCUS_PROVIDER_ID` | freeinference | Non-secret provider identity |
| `LOCUS_ROUTING_MODE` | `provider_routes` | `provider_routes` keeps environment-specific route boundaries; `unified` allows a neutral `/v1` frontdoor to route configured model IDs across providers after exact target authorization. It does not use caller keys to select providers. |
| `LOCUS_MAX_CONCURRENT_BACKGROUND` | (unset) | Optional gateway-wide cap for background inference reservations; enforced by both Python and Go physical admission. |
| `LOCUS_FREEINFERENCE_TOOL_NAME_TRANSLATION` | 0 | Opt in to translating invalid dotted FreeInference function names to deterministic provider-safe aliases and mapping responses back to the caller's names. Valid names remain unchanged. |
| `LOCUS_API_KEY` | (unset) | Primary upstream API key; when set, replaces client auth on forwarded requests |
| `LOCUS_STAGING_API_KEY` | (unset) | Staging upstream API key; when set, replaces client auth on `/staging/...` requests |
| `LOCUS_CREDENTIAL_MANAGER` | 0 | Enable durable provider/account credential selection and the local SeqPass recipient |
| `LOCUS_SHARED_CREDENTIAL_POLICY` | (empty) | Exact comma-separated identity pairs allowed to share one key (`identityA+identityB`); otherwise duplicate key values across environment or managed provider/account identities are rejected. Managed identities use `managed:<provider>/<account>`. |
| `LOCUS_CREDENTIAL_STORE_DIR` | `~/.local/state/locus/credentials` | Private durable credential metadata and encrypted-file store directory |
| `LOCUS_CREDENTIAL_SECRET_BACKEND` | auto | `auto`, `keyring`, or `encrypted-file`; plaintext and memory backends are refused by the live runtime |
| `LOCUS_CREDENTIAL_SOCKET` | (unset) | Optional recipient-only Unix socket for SeqPass credential handoffs |
| `LOCUS_CREDENTIAL_TARGETS` | (unset) | Comma-separated `provider:account` pairs naming the credential targets the managed credential store may bind; an unset value binds no target, and a malformed pair fails at startup |
| `LOCUS_CREDENTIAL_UIDS` | (unset) | Comma-separated kernel-authenticated UIDs allowed to submit local credential handoffs |
| `LOCUS_ALLOW_LEGACY_CREDENTIAL_PASSTHROUGH` | 0 | Explicitly allow forwarding a caller-supplied provider key when no gateway-owned route key or managed credential is available |
| `LOCUS_MAX_INBOUND_CONNECTIONS` | 128 | Bounded inbound workers; additional connections wait in a bounded listen backlog |
| `LOCUS_REQUIRE_GUARD` | 0 | Require the shared runaway guard to be loadable; when it is required and cannot be loaded, startup refuses to run |
| `LOCUS_GUARD_DIGEST` | (unset) | sha256 hex digest pin for the qualified guard artifact; when set, startup refuses to run unless the loaded guard's artifact file hashes to exactly this value |
| `LOCUS_REQUEST_HEADER_TIMEOUT` | 15 | Aggregate request-line and header deadline in seconds |
| `LOCUS_REQUEST_BODY_TIMEOUT` | 120 | Aggregate upload deadline in seconds |
| `LOCUS_MAX_SSE_EVENT_SIZE` | 1048576 | Maximum buffered SSE event size in bytes |
| `LOCUS_SSE_READ_SIZE` | 16384 | Upstream streaming read size; maximum 16384 bytes |
| `LOCUS_STREAM_RESPONSE_PROFILE` | `long_running` | `long_running` preserves long generations; explicit `interactive` bounds uncommitted SSE responses |
| `LOCUS_INTERACTIVE_MAX_UNCOMMITTED_SECONDS` | 30 | Interactive no-answer deadline; accepted calibration values are 15, 30, or 45 seconds, independent of the idle timeout |
| `LOCUS_INTERACTIVE_DEFAULT_MAX_OUTPUT_TOKENS` | 1024 | Interactive-profile output default used only when the client provides no valid output limit; model maximum can lower it |
| `LOCUS_MAX_USAGE_JSON_BYTES` | 4194304 | Maximum response JSON retained for usage extraction |
| `LOCUS_INPUT_GUARD_MODE` | `observe` | `observe` records oversized estimates; `enforce` rejects requests above an explicit input-token limit before dispatch |
| `LOCUS_INPUT_WARN_TOKENS` | 0 (unset) | Global warning threshold for the conservative serialized-body token estimate |
| `LOCUS_INPUT_HARD_LIMIT_TOKENS` | 0 (unset) | Global per-request input-token ceiling; zero leaves it unset |
| `LOCUS_REQUEST_COST_WARN_USD` | 0 (unset) | Optional per-request estimated-cost investigation threshold; it reports a signal and never blocks delivery |
| `LOCUS_CLIENT_IDENTITY_MODE` | cooperative | `cooperative` (self-declared local labels) or `authenticated` (gateway credential required) |
| `LOCUS_SECURITY_PROFILE` | `compatibility` | `compatibility` preserves existing policy; `hardened` requires authenticated identity on every route and explicit traffic/provider/account/model grants per client |
| `LOCUS_DEPLOYMENT_PROFILE` | `local` | `service` requires a loopback bind, hardened authenticated clients, an application-key store, status credential, explicit trusted proxy CIDRs, HTTPS external ingress declaration, and inference-only public routes |
| `LOCUS_EXTERNAL_INGRESS_URL` | (unset) | HTTPS origin for the separately deployed TLS ingress; required by the `service` profile |
| `LOCUS_EXTERNAL_INGRESS_AUTHENTICATION` | (unset) | Non-empty declaration of the ingress authentication mechanism; required by the `service` profile |
| `LOCUS_EXTERNAL_INGRESS_PUBLIC_ROUTES` | (unset) | Comma-separated allowlist from `/v1/*` and `/anthropic/*`; required by the `service` profile |
| `LOCUS_ALLOW_UNVERIFIED_CREDENTIAL_ROTATION` | 0 | In `hardened` mode, explicitly allow promoting a managed replacement when its provider has no validation API; otherwise rotation is denied |

| `LOCUS_CLIENT_CREDENTIALS` | (unset) | Comma-separated `name:secret` pairs; required for `authenticated` mode unless `LOCUS_CLIENT_KEY_STORE` is configured |
| `LOCUS_CLIENT_KEY_STORE` | (unset) | Absolute path to a verifier-only store for dashboard-issued `locus_*` application keys; `.sqlite3`/`.sqlite`/`.db` paths select transactional SQLite, other paths retain the JSON backend; requires authenticated mode and an explicit production environment inventory |
| `LOCUS_CLIENT_KEY_MODE` | `hybrid` | `unified` keys inherit the client's full explicit grants; `provider_isolated` requires each key's assigned routes to resolve to one provider; `hybrid` also permits narrower per-key provider/account/model restrictions |
| `LOCUS_CLIENT_KEY_MAX_AGE_SECONDS` | (unset) | Optional application-key expiry; expired keys stop authenticating. Rotation remains an explicit staged delivery action. |
| `LOCUS_CLIENT_KEY_RENEW_BEFORE_SECONDS` | 0 | Mark application keys due this many seconds before expiry; requires a maximum key age. |
| `LOCUS_PRODUCTION_ENVIRONMENTS` | (unset) | Comma-separated exact route names eligible for dashboard-issued application keys; required with `LOCUS_CLIENT_KEY_STORE`; `staging` is always excluded |
| `LOCUS_CLIENT_PERMISSIONS` | (empty) | Per-client permission grants, format `name:perm,perm;other:perm` |
| `LOCUS_CLIENT_QUOTAS` | (empty) | Per-client quotas, format `name:key=value;other:key=value`; `max_input_tokens_per_request` overrides the selected model and global hard limit |
| `LOCUS_ACCOUNT_CAPACITY_LIMITS` | (empty) | JSON array of `{ "provider": "…", "account": "…", "max_concurrent_requests": N }` operator concurrency ceilings; each limit applies to that exact provider/account pair. Empty means no configured account ceiling, not a verified upstream entitlement. TOML supports repeated `[[account_capacity_limits]]` records with the same three fields. |
| `LOCUS_PRIORITY_CLIENTS` | (empty) | Authenticated client names allowed to assert request priority |
| `LOCUS_ACCOUNTING_MODE` | `memory` | `disabled`, `memory`, `durable`, or `sqlite`; durable modes require `LOCUS_LEDGER_PATH` |
| `LOCUS_BUDGET_MODE` | `observe` | `observe` records usage without denying requests; `enforce` requires durable accounting, a valid price file, and at least one spend limit |
| `LOCUS_LEDGER_PATH` | (unset) | SQLite WAL spend ledger path for `durable`/`sqlite` accounting and required spend enforcement |
| `LOCUS_PRICES_PATH` | (unset) | Versioned provider/model price table; required for spend enforcement |
| `LOCUS_REQUIRE_PRICING` | 0 | Refuse startup if pricing is required but no price table is configured |
| `LOCUS_GLOBAL_DAILY_SPEND_USD` | (unset) | Optional gateway-wide daily USD limit; applies in `enforce` mode |
| `LOCUS_PROCESS_COUNT` | 1 | Declared gateway process count; enforced budgets refuse values above one because no shared cross-process reservation authority is implemented |
| `LOCUS_STATUS_API_KEY` | (unset) | Separate credential required by detailed status and mutating operator control endpoints |
| `LOCUS_CONTROL_SOCKET` | state-directory default | Authenticated Unix socket for operator status, drain, stop, and route enable/disable commands; uses `LOCUS_STATUS_API_KEY` |
| `LOCUS_ACTIVE_RELEASE_DESCRIPTOR` | `/usr/local/share/locus/active-release.json` | Root-controlled active-application descriptor read by the canonical CLI launcher and operator profile resolver |
| `LOCUS_SYSTEM_OPERATOR_SOCKET` | `/run/locus-operator/control.sock` | Dedicated `SO_PEERCRED`-authenticated human-operator Unix socket path for system-service deployments |
| `LOCUS_OPERATOR_AUTH_MODE` | (unset) | Optional explicit operator control authentication mode override (`peercred`) for isolated testing |
| `LOCUS_QUALIFICATION_MODE` | 0 | Marks isolated qualification profile resolution for non-production rehearsal environments |
| `LOCUS_DEV_STATE_DIR` | `~/.local/state/locus-dev` | Isolated per-user state and control socket directory used by `locus-dev` (never targets production paths) |
| `LOCUS_DEV_PORT` | `18869` | Default loopback HTTP port used by `locus-dev` (distinct from installed production) |
| `LOCUS_CONTROL_URL` | (unset) | Explicit remote control URL declaration; currently rejected fail-closed as unsupported by the Unix-socket CLI |
| `LOCUS_START_PAUSED` | 0 | Initialize the existing admission authority in draining state before opening the listener; only an authenticated operator `locus resume` accepts requests |
| `LOCUS_OPERATIONAL_VIEWS` | 0 | Enable opt-in operational views and provider readiness; the deprecated gateway aliases remain accepted. |
| `LOCUS_PROVIDER_PROBE_INTERVAL_SECONDS` | 0 | Opt-in body-free GET model-metadata probes; 60–86400 seconds, requires `LOCUS_OPERATIONAL_VIEWS=1`, max 16 routes per cycle and 2-second request timeout. Evidence is marked stale after two intervals. Probes establish metadata API reachability only, not inference readiness, and may count against provider API rate limits. |
| `LOCUS_CREDENTIAL_HEALTH_FILE` | (unset) | Persist managed-credential quota/auth exclusions across restarts; unreadable snapshots refuse startup/reload |
| `LOCUS_ALLOW_INSECURE_UPSTREAM_AUTH` | 0 | Explicitly permit sending an upstream key to a remote HTTP endpoint |
| `LOCUS_ALLOW_LOOPBACK_HTTP` | 0 | Explicitly permit cleartext HTTP to loopback upstreams through strict HTTPS-only adapters (local test/sidecar fixtures) |
| `LOCUS_UPSTREAM_CONNECTION_REUSE` | 0 | Opt all eligible provider adapters into bounded HTTP/1.1 keep-alive; disabled by default |
| `LOCUS_UPSTREAM_CONNECTION_REUSE_PROVIDERS` | (empty) | Comma-separated provider IDs opted into keep-alive while the global setting stays off |
| `LOCUS_MAX_CONCURRENT` | 256 | Hard gateway-wide concurrent request ceiling |
| `LOCUS_MAX_PER_CLIENT` | 64 | Max concurrent per client |
| `LOCUS_MAX_PER_CREDENTIAL` | 64 | Max concurrent requests using one upstream credential |
| `LOCUS_MAX_PER_MODEL` | 32 | Initial concurrent requests per model |
| `LOCUS_PROVIDER_LIMITS` | (empty) | Independent per-provider ceilings as `name=int,name=int` (for example `meta=8,openrouter=4`); 0 disables that provider-specific cap while the global ceiling still applies. Empty means no provider-specific cap is configured: the global `LOCUS_MAX_CONCURRENT` ceiling applies, and when more than one provider is configured each also receives a derived fair ceiling of `max(1, global - (providers - 1))` so a saturated provider cannot consume every gateway slot. The installed launcher supplies a BOOTSTRAP safety bound of 32 per bundled route when this is unset: that bound is a limit, not a calibrated throughput claim, and a measured limit replaces it |
| `LOCUS_MAX_QUEUE_WAIT` | 25 | Queue wait seconds; values above 25 are capped |
| `LOCUS_MODEL_CEILING` | 128 | Adaptive per-model ceiling; bounded by provider and gateway capacity |
| `LOCUS_CB_THRESHOLD` | 3 | qualifying failures in the sliding window to open a route |
| `LOCUS_CB_WINDOW` | 10 | Circuit failure window in seconds |
| `LOCUS_CB_RECOVERY` | 30 | Base OPEN cooldown before a probe |
| `LOCUS_CB_MAX_RECOVERY` | 300 | Maximum bounded recovery backoff |
| `LOCUS_CB_PROBE_MAX` | 1 | Maximum concurrent HALF_OPEN probes |
| `LOCUS_COOLDOWN_BASE` | 5 | Base cooldown seconds after 429 |
| `LOCUS_COOLDOWN_MAX` | 120 | Max cooldown seconds |
| `LOCUS_429_STREAK_RESET` | 300 | Idle seconds before a new 429 starts a fresh cooldown streak |
| `LOCUS_RETRY_BASE` | 1 | Initial gateway retry backoff seconds |
| `LOCUS_RETRY_MAX` | 30 | Maximum gateway retry backoff seconds |
| `LOCUS_RETRY_JITTER` | 0.1 | Retry backoff jitter ratio |
| `LOCUS_RETRY_TOTAL` | 600 | Absolute logical-request budget in seconds, including admission, provider attempts, backoff, and retry admission; matches the default upstream lifecycle bound |
| `LOCUS_LIFECYCLE_V2` | bundled launcher sets `1` unless an explicit compatibility override is set | Safe replay policy: ambiguous execution outcomes terminate uncertain instead of being replayed |
| `LOCUS_LEGACY_UNKNOWN_RETRY` | (unset) | Explicit compatibility override that can replay an unknown outcome; may duplicate a provider operation |
| `LOCUS_MAX_RETRIES_SMALL` | 4 | Internal retry budget below 16k estimated input tokens |
| `LOCUS_MAX_RETRIES_MEDIUM` | 3 | Internal retry budget from 16k to 64k estimated input tokens |
| `LOCUS_MAX_RETRIES_LARGE` | 0 | Internal retry budget from 64k to 128k estimated input tokens |
| `LOCUS_MAX_RETRIES_VERY_LARGE` | 0 | Internal retry budget at or above 128k estimated input tokens |
| `LOCUS_LOG_FILE` | (auto) | Reuses an existing legacy log path when present; otherwise writes under `~/.local/state/locus/` |
| `LOCUS_LOG_ENABLED` | 1 | Enable request logging |
| `LOCUS_DASHBOARD_GATEWAY` | http://127.0.0.1:18769 | Base URL the local dashboard queries for gateway status. Read by `gateway/dashboard.py`; the `--gateway` flag takes precedence. |
| `LOCUS_DASHBOARD_LOG_FILE` | (empty) | Request log the dashboard falls back to when the gateway status source is unavailable. The `--log-file` flag takes precedence. |
| `LOCUS_JEV_CREDENTIAL_FINGERPRINT` | (empty) | One-way fingerprint the operator declares for the active JEV credential. The startup receipt reports `source_fingerprint_matches` only when this equals the fingerprint computed from the live secret; a mismatch leaves the source label `unverified`. The value is a one-way digest, never the secret. |
| `LOCUS_JEV_CREDENTIAL_SOURCE_LABEL` | (empty) | Human-readable source label reported for the JEV credential in the startup receipt. It is published only when `LOCUS_JEV_CREDENTIAL_FINGERPRINT` matches the live secret; otherwise the label stays `unverified`. |

The authenticated `locus doctor` report and dashboard overview show the
effective security profile, client identity mode, and whether legacy
credential passthrough is enabled. Compatibility mode remains available for
development; it must not be mistaken for the hardened production profile.

Additional settings the gateway reads through the canonical environment
resolver. Every default below is the value the code actually applies.

| Variable | Default | Meaning |
|---|---|---|
| `LOCUS_CAPACITY_MODE` | python | Physical admission authority for each installed runtime generation: python, shadow, or go. The setting is validated before publication and snapshotted into the generation. |
| `LOCUS_ADAPTIVE_CAPACITY_MODE` | shadow | Adaptive capacity controller mode: shadow (recommendations only, no learned-target mutation), enforce (planner-only changes from comparable concurrency/throughput evidence), or disabled |
| `LOCUS_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH` | 0 | Allow a provider that is not registered in the configured environment map to pass through; off by default |
| `LOCUS_CB_MAX_OPEN_CYCLES` | 3 | Maximum circuit-breaker OPEN cooldown cycles before the route is treated as exhausted |
| `LOCUS_CLIENT_TIMEOUT` | 150 | Total client-side request timeout in seconds |
| `LOCUS_CONNECT_TIMEOUT` | 30 | Upstream connect/TLS setup timeout in seconds |
| `LOCUS_COOLDOWN_JITTER` | 0.1 | Cooldown backoff jitter ratio |
| `LOCUS_COOLDOWN_MAX_CONCURRENT` | 1 | Concurrent requests permitted while a route is in cooldown |
| `LOCUS_COOLDOWN_MAX_SECONDS` | 120 | Explicit cooldown ceiling in seconds; when unset it inherits `LOCUS_COOLDOWN_MAX` (default 120), so it is not independent of that setting unless you set it explicitly |
| `LOCUS_COOLDOWN_MULT` | 2 | Cooldown backoff multiplier |
| `LOCUS_DASHBOARD_INDEX_PATH` | (empty) | Explicit telemetry index path for the local dashboard; empty uses the default state location |
| `LOCUS_BATCH_JOB_STORE_PATH` | (empty) | Explicit SQLite path for durable batch job records; empty uses the default `~/.local/state/locus/batch-jobs.sqlite3` state location |
| `LOCUS_BATCH_ENABLED` | 0 | Master switch for batch inference; disabled by default and never enabled implicitly. When 0, `/v1/batches` submissions are rejected with a typed `batch_disabled` error |
| `LOCUS_BATCH_EXECUTION_MODE` | provider_default | Default batch execution mode when a submission does not declare one: `provider_default` (native only if the provider declares a native batch API AND is allowlisted in `LOCUS_BATCH_NATIVE_PROVIDERS`), `native` (require both declaration and allowlist, fail-closed), or `gateway_managed` (local executor under admission control) |
| `LOCUS_BATCH_NATIVE_PROVIDERS` | (empty) | Operator allowlist of providers permitted to use native batch delegation (comma-separated). Empty means native is never auto-selected and explicit native fails closed |
| `LOCUS_BATCH_MAX_TOTAL_PAYLOAD_BYTES` | 16777216 | Total serialized payload cap for one batch job's staged requests (not only per-request) |
| `LOCUS_BATCH_STAGING_RETENTION_SECONDS` | 86400 | Retention before a staged resume payload expires and is deleted |
| `LOCUS_BATCH_MAX_JOB_SIZE` | 1000 | Hard ceiling on the number of requests one batch job may carry |
| `LOCUS_BATCH_MAX_ACTIVE_JOBS` | 4 | Ceiling on simultaneous active (pending/queued/running/uncertain) jobs; 0 is unlimited |
| `LOCUS_BATCH_SCHEDULING_PRIORITY` | 2 | Admission priority the gateway-managed executor uses per request (0=primary .. 2=background, 3=lowest) so batch work yields to interactive traffic |
| `LOCUS_BATCH_BUDGET_USD` | 0 | Daily USD spending ceiling enforced across native batch execution under enforce budget mode. Zero is unlimited/unset. |
| `LOCUS_BATCH_RETENTION_SECONDS` | 0 | Retention window for terminal (completed/cancelled/failed) jobs before a list/read prunes them; 0 keeps them indefinitely |
| `LOCUS_BATCH_CLIENT_PERMISSIONS` | (empty) | Per-client batch allow/deny grants as `name:allow,name:deny`; `deny` rejects a client's submissions even when batch is enabled |
| `LOCUS_BATCH_PROVIDER_PERMISSIONS` | (empty) | Per-provider batch allow/deny grants as `name:allow,name:deny`; `deny` rejects submissions against that provider |
| `LOCUS_BATCH_FOREGROUND_HEADROOM_ENABLED` | 0 | Opt-in foreground headroom reservation for native batch submission. Disabled by default |
| `LOCUS_BATCH_FOREGROUND_HEADROOM_RESERVE` | 1 | Foreground admission slots kept free when headroom reservation is enabled |
| `LOCUS_BATCH_SUPERVISOR_MAX_CONCURRENT_POLLS` | 10 | Maximum number of concurrent remote status polls executed by the batch supervisor |
| `LOCUS_BATCH_SUPERVISOR_BASE_BACKOFF_SECONDS` | 1.0 | Initial backoff delay in seconds between remote batch polling attempts |
| `LOCUS_BATCH_SUPERVISOR_MAX_BACKOFF_SECONDS` | 60.0 | Maximum backoff delay ceiling in seconds between remote batch polling attempts |
| `LOCUS_BATCH_SUPERVISOR_SCAN_INTERVAL_SECONDS` | 5.0 | Interval in seconds between background supervisor scans for active batch jobs |
| `LOCUS_DEFAULT_MAX_OUTPUT_TOKENS` | 0 | Default output-token reservation when the request declares none; 0 leaves it unset |
| `LOCUS_DEGRADED_MAX` | 2 | Concurrent requests permitted while a route is degraded |
| `LOCUS_DEGRADE_MIN_MODELS` | 2 | Minimum eligible models required before a route is treated as degraded |
| `LOCUS_DOWNSTREAM_WRITE_TIMEOUT` | 30 | Downstream write timeout in seconds |
| `LOCUS_FIRST_BYTE_TIMEOUT` | 30 | Upstream first-byte timeout in seconds |
| `LOCUS_FOREGROUND_RESERVE` | (empty) | Dedicated foreground capacity reserve; background requests cannot consume reserved slots |
| `LOCUS_FUSE` | 1 | Enable the runaway/stub fuse |
| `LOCUS_FUSE_BACKSTOP_TOKENS` | 2000000 | Absolute token backstop before the fuse stops a request |
| `LOCUS_FUSE_LARGE_PROMPT` | 32000 | Input-token threshold that counts a prompt as large |
| `LOCUS_FUSE_MAX_ATTEMPTS` | 12 | Maximum attempts the fuse allows for one logical request |
| `LOCUS_FUSE_RESET` | 900 | Seconds of no progress after which the fuse resets |
| `LOCUS_FUSE_WASTED_TOKENS` | 4000000 | Wasted-token threshold that trips the fuse |
| `LOCUS_LATENCY_HOLD` | 10 | Seconds a contracted-latency baseline is held before it can be rebuilt |
| `LOCUS_LATENCY_MIN_SAMPLES` | 8 | Minimum samples required before a latency baseline is used |
| `LOCUS_LATENCY_RATIO` | 2.0 | Latency contraction ratio that triggers degradation |
| `LOCUS_LATENCY_RATIO_PER_MODEL` | (empty) | Per-model ratio overrides (model=ratio,…). TOML config-file form: `[gateway]` `latency_contraction_ratio_by_model = {"model-id" = 3.0}` |
| `LOCUS_LATENCY_WINDOW` | 32 | Sliding window of samples used for the latency baseline |
| `LOCUS_LONG_FAILURE_THRESHOLD` | 2 | Consecutive long failures that mark a route unhealthy |
| `LOCUS_LONG_FAILURE_WINDOW` | 180 | Window in seconds for the long-failure threshold |
| `LOCUS_MAX_BODY` | 67108864 | Maximum accepted request body size in bytes (64 MiB) |
| `LOCUS_MAX_CLIENT_HISTORY` | 256 | Bounded number of tracked client identities |
| `LOCUS_MAX_CONCURRENT_BACKGROUND` | (empty) | Dedicated ceiling on concurrent background requests; empty leaves background concurrency unconstrained |
| `LOCUS_MAX_QUEUE` | 64 | Maximum queued requests |
| `LOCUS_MAX_QUEUED_PER_CLIENT` | 16 | Maximum queued requests per client |
| `LOCUS_PRECOMMIT_BEST_EFFORT` | 0 | Best-effort precommit mode: release a stalled stream instead of failing it; off by default |
| `LOCUS_READ_IDLE_TIMEOUT` | 150 | Upstream read-idle timeout in seconds |
| `LOCUS_RESPONSE_HEADER_TIMEOUT` | 30 | Upstream response-header timeout in seconds |
| `LOCUS_STREAM_TIMEOUT` | 600 | Total streaming response timeout in seconds |
| `LOCUS_STUB_DETECT` | 1 | Enable stub-phrase detection on streaming responses |
| `LOCUS_STUB_EMPTY` | 1 | Treat an empty response as a stub |
| `LOCUS_STUB_LARGE_PROMPT` | 32000 | Input-token threshold that counts a prompt as large for stub detection |
| `LOCUS_STUB_MIN_CHARS` | 1 | Minimum accumulated characters before stub detection applies |
| `LOCUS_STUB_PHRASES` | 1 | Enable stub-phrase matching on streaming responses |
| `LOCUS_STUB_RETRY_BUDGET` | 1 | Enable the stub retry budget |
| `LOCUS_TIMEOUT` | 600 | Absolute per-request lifetime in seconds |

The bundled `ops/launch_locus.py` launcher accepts provider keys from their
canonical `LOCUS_*` variables or compatible legacy aliases. On systemd, it can
also read distinct `LoadCredential=` files from `CREDENTIALS_DIRECTORY`:
`jev-api-key`, `openrouter-api-key`,
`freeinference-production-api-key`, `freeinference-staging-api-key`,
`nvidia-nim-api-key`, `freetheai-api-key`, and `meta-api-key`. An explicit
environment value takes precedence for that same provider identity. Keys are
never borrowed from another provider, and the launcher does not read the old
shared plaintext `upgrade.txt` file. The service unit must provision any
required systemd credentials before this source can start with them.

The gateway launcher normally stores its private client/status secrets and
durable state under the invoking user's Locus state directory. A system
service can set `LOCUS_STATE_DIR` to its systemd-managed private
`StateDirectory`, `LOCUS_CONFIG_DIR` to its external configuration directory,
and `LOCUS_RUNTIME_DIR` to its systemd-managed runtime directory. State and
runtime paths must be absolute; the launcher verifies the configured state
path and enforces mode `0700`. Gateway, CLI, batch and credential owners resolve
the gateway service state root while keeping their per-store overrides. The
system dashboard has a separate UID and state root; it receives only the
gateway status key through `LoadCredential=` and reads sanitized request logs
from the `locus-logs` group. It does not share the gateway's credential or
authority-socket access. Interactive installs retain their existing defaults.

`ops/systemd/locus-gateway-qualification@.service` is a temporary service
template for exercising an installed application release as `locus-gateway`.
It binds only to `127.0.0.1:18770`, allows loopback network traffic only,
uses separate state/runtime/log directories, and has no boot-install section.
Its root-managed per-release runtime environment and synthetic credential
belong under `/etc/locus-gateway-qualification/<release-id>/`; never point
that credential source at production credentials. The
`LOCUS_CAPACITY_MODE` in that environment selects Python, shadow, or Go for
the same release.

`ops/migrate_locus_state.py` handles content-free state inventories. Use
`inventory --discover` to enumerate existing state through current path
owners, or `inventory --inventory FILE` to validate an explicit inventory.
Discovery refuses configured durable sources that are missing and excludes
systemd-delivered credentials, whose source files remain owned by credential
delivery. Use `prepare` or `rehearse` to make a verified snapshot, `verify` to
recheck it, and `apply` or `restore` only with quiesced writers. SQLite files
use SQLite's backup API so committed WAL data is included; other files require
writer quiescence. Mutating operations take the existing deployment execution
lock. Applying or restoring always creates a new state root and refuses to
overwrite an existing one. Applying copies the verified snapshot and leaves
the original available as rollback evidence after the candidate writes new
state. `apply` and `restore` accept `--owner UID:GID` to assign a dedicated
service identity to the new tree; changing ownership to another identity
requires root. This is a snapshot tool; it does not stop services, change
service configuration, or authorize production migration.

The launcher forwards its command-line arguments to the gateway parser, so
`--config FILE` (and other gateway flags) take effect in production launches.
A `LOCUS_CONFIG_FILE` variable is a persistent alternative with lower
precedence than an explicit `--config`; the resolved file is checked for
existence and readability, then its TOML, schema, declared-model syntax, and
`GatewayConfig` rules are validated before launcher key loading, local state
initialization, or listener startup. Generation-specific reference and
credential-isolation checks still run when the gateway builds the serving
generation. A missing or invalid config file aborts startup with a nonzero
exit.

Traffic attribution records the accepted TCP peer and a separately classified
effective source IP. `X-Forwarded-For` is ignored unless the socket peer is
inside an explicitly configured `LOCUS_TRUSTED_PROXY_CIDRS` network; malformed
trusted chains fail closed to unknown, and `Forwarded` is not consumed. A
loopback address identifies the local proxy connection, not the originating
program or machine. The configured provider hostname is not evidence of the
resolved upstream peer or public egress address. These request records are
available only through the authenticated local dashboard. Historical address
retention currently follows request-log/index retention; deployments need an
explicit retention policy before long-term IP history is qualified.

Inference `POST` calls are treated as non-idempotent. Locus replays one only
when execution evidence proves the previous attempt was not sent or did not
execute. A generic upstream 429 is not proof of non-execution: an aggregator
may relay a downstream provider's response, so Locus records the result as
`UNCERTAIN`, returns `504 UPSTREAM_OUTCOME_UNCERTAIN`, and does not replay it.
Received 5xx responses are also not automatically replayed for inference POSTs.
Provider adapters default to no retry support; a provider-specific replay
contract and request-level idempotency must both be declared before an
executed failure can be retried. Rate-limit cooldown still applies to later
requests. `LOCUS_RETRY_TOTAL` covers admission, the first attempt, backoff,
and retry admission.

The interactive stream profile is opt-in. It fails a response with a typed
incomplete outcome if no response-qualifying evidence (answer/tool output or a
validated Responses start) arrives before its absolute uncommitted deadline,
even while reasoning or other bytes continue to arrive. It does not expose
reasoning or replay the inference request. The default `long_running` profile
keeps the existing long-generation behavior.

### Operating limits and administrative controls

- A multi-route generation uses one gateway-wide admission budget. A
  single-route deployment uses a shared budget only when
  `LOCUS_SHARED_ADMISSION=1` is set.
- Client concurrency allowances are scoped to the provider/account route. The
  same client label can therefore have separate allowances on separate routes.
- Enforced admission and reservation coordination are single-process. Locus
  refuses enforced multi-process accounting rather than claiming a shared
  reservation authority it does not provide.
- Provider-confirmed quota and authentication failures are recorded against
  the exact managed credential ID and version. They block later dispatches
  for that version; a rotated version or sibling key remains independent.
  Set `LOCUS_CREDENTIAL_HEALTH_FILE` to preserve exclusions across restarts.
- The Unix control socket uses `LOCUS_STATUS_API_KEY` as its operator token.
  `disable_route` is checked again at dispatch and prevents new upstream
  calls; `enable_route` restores the route when no static policy disables it.

## Operations dashboard

Install the package and start the dashboard in another terminal:

```bash
locus-dashboard --gateway http://127.0.0.1:18769 --port 18800
```

Open `http://127.0.0.1:18800`. An authenticated shared event stream publishes
live gateway capacity and indexed telemetry every two seconds; HTTP snapshot
polling remains available when the stream is disconnected. The active page
refreshes its detailed data every five seconds, while charts and request
history refresh every 30 seconds. The Overview keeps current gateway capacity
separate from settled request, token, retry, cache, and cost history. Reported
and estimated usage remain distinct, and estimated cost is never labeled as
billed cost. Settled telemetry is reported as current only when the
incremental index has actually caught up to the request log: the live
snapshot drains a bounded number of ingest batches per snapshot, completeness
compares each tracked source's indexed offset against the file's current
size, and an explicit stat/inode verification must pass. An explicit gateway
log-source mismatch blocks current; a gateway disconnect or an older gateway
that does not report its log source (unknown source) does not by itself make
readable local telemetry unavailable. Fully consumed historical
rotated/missing sources (indexed offset at or beyond the last recorded
size) are reported as informational warnings only and do not invalidate
verified current-source telemetry; missing sources with unindexed bytes
and unread/unverifiable sources remain failures. The dashboard tracks
SSE event freshness separately from HTTP fallback snapshot freshness, so
a successful poll cannot report a stalled stream as connected, and
user-initiated policy Add/Remove edits are preserved across polling
(server-driven rendering does not mark the form dirty). Final request outcomes are grouped by attribution
into verified success, upstream failure, client
disconnect, uncertain execution, precommit failure, delivery failure,
admission denial, and other or unknown outcomes. Selecting a category opens
the matching request records in Traffic. Create the separate local dashboard
administrator account with `locus admin create`; passwords are entered through
hidden prompts and stored as scrypt verifiers in a private state directory.
`locus admin password` changes the password and invalidates existing sessions.
The dashboard does not use the gateway status key as a user password. It issues
bounded, expiring server-side sessions in HttpOnly, same-site cookies and
requires same-origin requests for changes. Login, logout, authorization
failures, password changes, route changes, policy changes, and key rotations
are recorded in a private JSONL audit file adjacent to the administrator
account. Set `LOCUS_DASHBOARD_ADMIN_FILE` to choose the account file and its
audit file location. Settings covers
admission/retry and provider limits. Policies also edits client permissions,
quotas, priority grants, provider/model routing data, and route enablement;
config changes publish through the authenticated, generation-checked reload
path, which requires `LOCUS_CONFIG_RELOAD`, and update only the active runtime
generation; update the startup TOML separately to preserve changes across
restarts. Credentials lists safe metadata
for managed provider keys, creates a provider/account key, and rotates keys in
the managed credential store. Provider validation and revocation are reported
only when the provider adapter supports them. Environment-based keys still
require deployment configuration. When the verifier-only client-key store is
configured, Credentials also issues, rotates, and revokes Locus inference keys
scoped to configured production routes. Client permissions and quotas remain
in Policies; the dashboard will not issue a key without the required explicit
client grants. Credentials distinguish three sources: environment/systemd
provider keys (live deployment keys, changed only in deployment
configuration), optional managed provider credentials (available only when
the managed store is configured; actions are disabled with the reason
otherwise, and nothing is auto-enabled or migrated), and application keys
(caller credentials, not provider keys). Each application-key version shows
its latest successful use observed in the indexed request history; incomplete
or unverifiable telemetry is shown as Unknown. The Batches view includes a
composer (provider/route, account, model, execution mode, JSON/JSONL
requests, preview-before-submit) and job inspection; batch submission
remains disabled until explicitly enabled in policy. Submitted gateway-managed
jobs dispatch through the admission-controlled executor and transition
PENDING (waiting for executor) → RUNNING → terminal, never reporting a
pending job as executing; native delegation fails closed when unsupported.
The composer submits through the dashboard operator session to the gateway
control endpoint under the status credential. The
launcher stores the mode-0600 status key; the dashboard discovers it from the
gateway state directory. The dashboard accepts only loopback binds and
gateway URLs and uses local HTTP, so it is for local operator access rather
than exposure through a network proxy. IBM Plex
Sans and Mono are self-hosted with the dashboard; their OFL license ships in
the gateway package, so the UI does not load fonts from a third-party host.

For dashboard development, install the checkout in editable mode and launch
with `--dev`:

```bash
python -m pip install -e .
locus-dashboard --dev --gateway http://127.0.0.1:18769 --port 18800
```

Edits to `gateway/dashboard.html` reload in the open browser automatically;
the shared live event stream refreshes every two seconds, active-page detail
refreshes every five seconds, and historical panels refresh every 30 seconds.

The JSONL writer detects rename-and-create log rotation and reopens the new
file. Configure retention with the host's log rotation policy. If logging is
enabled but the file cannot be opened at startup, the gateway refuses to start;
runtime write failures emit one warning and set
`telemetry_logging_degraded` in status.

### Client identity, permissions and quotas

#### Identity modes

`LOCUS_CLIENT_IDENTITY_MODE` selects how the gateway decides who is calling.

- **`cooperative` (default)** — the client must send a stable
  `X-Locus-Local-Client` label on every inference request. The gateway rejects a
  missing, malformed, or oversized label with a typed 400; an API path names a
  protocol, not the application using it. There is no authentication: the
  label separates fairness buckets among cooperating local clients, and a
  caller can change it per request. Do not use labels to evade limits. The gateway refuses
  any non-loopback bind address (`LOCUS_BIND` accepts only `127.0.0.1`,
  `::1`, and `localhost`), so this mode is only reachable locally.
- **`authenticated`** — the client MUST present `X-Locus-Gateway-Credential`
  matching one of the `LOCUS_CLIENT_CREDENTIALS` secrets. The identity is the
  credential's configured name, not the caller's label. A missing or invalid
  credential is rejected with 401 **before the request body is read**, so an
  unauthenticated caller cannot make the gateway buffer a large body.
  There is no fallback to cooperative mode.
  When `LOCUS_CLIENT_KEY_STORE` is enabled, a Locus-issued
  `Authorization: Bearer locus_<key-id>_<secret>` is also accepted. The bearer secret is
  returned only when created or rotated; only a salted verifier is persisted.
  For explicitly environment-prefixed routes, including a prefix naming the
  primary environment, its allowed environment set is checked before
  request-body processing. Only the unprefixed primary `/v1`
  frontdoor with unified routing, the key is authenticated before body read;
  its environment, provider, account, and model scopes are then intersected
  with the resolved executable target before admission. The key is always
  stripped before upstream forwarding. Dashboard issuance requires
  `LOCUS_PRODUCTION_ENVIRONMENTS`, an explicit inventory of configured
  production routes; the environment named `staging` is never eligible.

Application keys authenticate an existing configured client identity; they do
not create grants or quotas. To use one shared access key, issue a key for one
client name and distribute it to the tools or provider profiles that should
share that identity and its policy. MuseFI is a Muse provider profile and can
use the `muse` identity; it does not need a separate client name. To isolate a
separate application, configure a distinct client name with its own explicit
permissions and quotas, then issue a key for that name. Creation allows one
active key per name by default; an operator may explicitly allow multiple.
When grants are missing, the dashboard plan shows the exact permission
additions for the principal and the policy generation they were reviewed
against. An explicit review action can publish those permissions through the
generation-checked policy path; it changes grants for every credential using
that principal and does not issue a key. This is a runtime-only publication;
quota limits remain an operator choice, with an optional positive concurrency
limit in the guided draft. Other quota dimensions can be edited in Policies.
The operator reviews the updated key plan and issues a key as a separate step.
Staged rotation also creates a temporary overlap so the replacement can be
distributed and verified before the predecessor is revoked. When several
keys are active, rotation or revocation requires an exact `key_id`.
Rotated keys retain one `key_family_id` and record predecessor/successor
links; only one live staged rotation may be pending in a family. Revoking the
staged candidate cancels that attempt, keeps the predecessor active, and
allows a replacement stage. The
dashboard's **Retire predecessor** action asks for the staged replacement key
and retires the predecessor only after verifying possession of that active
successor. The submitted value is not stored or included in audit metadata.
Application keys authorize inference only; dashboard
administration uses the separate operator session and gateway status key.

The operator CLI uses the same key administration service:

```sh
locus credentials list
locus credentials list --json
locus keys list
locus keys create muse --environment prod --provider opencode_go --account primary --model <model-id>
locus keys rotate <key-id> --stage
locus keys rotation status <candidate-key-id>
locus keys rotation commit <candidate-key-id>
locus keys rotation cancel <candidate-key-id>
locus keys retire <predecessor-key-id>
locus keys revoke <key-id>
```

`locus credentials list` reads the active gateway generation through its
authenticated local control socket. It shows provider, account, version,
status, expiry, fingerprint, and in-flight count; it never reads a credential
file or returns a secret reference or provider key.

Pass `--config <path>` after `keys` when the gateway uses a TOML file. Key
creation prints a validated grants, quotas, restrictions, and lifetime preview
without initializing or writing the key store, then asks for confirmation.
Repeat `--environment`, `--application`, `--model`, `--provider`, and
`--account` to set the same per-key fields available in the dashboard.
Rotation, retirement, revocation, staged cancellation, and rotation commit
also require confirmation. Use `--yes` only after reviewing the action and
key ID when running non-interactively. Creation and rotation print the one-time
secret to the terminal; retirement prompts for successor proof with hidden
input, never as a command-line argument. The staged candidate key ID is also
the rotation ID. Status reads its persisted predecessor link; cancel revokes
that candidate while preserving the predecessor only while the rotation is
pending, and commit checks hidden successor proof before retiring it.

`LOCUS_CLIENT_KEY_MODE` selects the issuance contract without adding another
authentication path. In `unified` mode, one Locus key inherits its named
client's complete explicit grants, which can cover multiple providers,
accounts, and models; key-specific narrowing fields are rejected. In
`provider_isolated` mode, each key's assigned routes must resolve to one
provider; that provider may still have multiple accounts. Each key stores that
provider and its assigned account scope, even when the named client has wider
grants, so requests cannot cross to another provider through the same route.
`hybrid` supports both unified grants and narrower per-key
provider/account/model restrictions.
On every request, principal grants, key restrictions, and the selected
executable target are intersected before admission; rotating or reloading a
key cannot widen an in-flight request's pinned policy.

The JSON application-key verifier store is limited to 1,000 records and 1 MiB.
For transactional storage, choose a `.sqlite3` path. To migrate a JSON store
without changing issued tokens, first stop writers, then run
`python3 ops/migrate_client_api_keys.py --source-json <old-path> --destination-sqlite <new-path>`.
The migration copies salted verifiers and metadata only; it never recovers or
prints plaintext keys. Verify the destination before setting
`LOCUS_CLIENT_KEY_STORE` to it and restarting through the normal deployment
workflow. Keep the source offline after cutover. SQLite verifier and
revocation rows are written transactionally inside the database. Rotation
also uses a separate append-only `<store>.revocations` journal to prevent a
stale database restore from reactivating a revoked key; a crash can leave the
journal and database at different generations, so cross-store rotation
reconciliation remains an open limitation. Rotation tombstones include the
expected successor ID, and SQLite fails closed if restored database state
cannot prove the reciprocal successor lineage; legacy tombstones rely on
lineage still present in SQLite. This detects an unreconciled restore but does
not make journal and database updates atomic. Do not restore the database alone
or treat a failed or uncertain rotation response as a completed rotation.

The `service` deployment profile does not open the Locus listener externally.
It requires the gateway to stay on loopback and declares an authenticated TLS
ingress that exposes only `/v1/*` and/or `/anthropic/*`. The declaration is
validated at startup; qualify the deployed ingress separately with
`python3 ops/probe_external_ingress.py https://<ingress-origin> --public-routes /v1/*`.
Supply ingress authorization and a Locus client key through the
`LOCUS_EXTERNAL_PROBE_AUTHORIZATION` and `LOCUS_EXTERNAL_PROBE_CLIENT_KEY`
environment variables. The probe reads model catalogs and verifies that
status, credential, application-key, reload, route, and batch control paths
are blocked; it sends no inference request.
The same fresh-store recovery applies when the active file is corrupt or
truncated: preserve it offline for investigation; do not repair it or restore
a backup in place. If an atomic replacement becomes visible but its directory
fsync fails, the authenticated create/rotate response returns the generated key once with
`durability_status: uncertain`; verify it before relying on it. If the process
stops before delivering that response, refresh the inventory and rotate the
visible key again. Use staged rotation when the old key must remain usable
until the replacement has been delivered and verified.

Never restore an application-key backup directly to the active store path.
An older snapshot can omit a later revocation and make a still-known token
valid again. For recovery, keep the snapshot offline for records, start with a
new empty store path, and issue new keys; do not merge old verifier records
into the active store. A verification that already opened the old atomic file
may finish while a revoke is in progress; verifications started after the
revoke returns read the replaced store and reject the revoked key.

For callers with provider, account, or model scope grants (including
application keys), `GET /v1/models` and `GET /anthropic/v1/models` return only
configured models whose executable targets pass that same effective policy
and credential-readiness check. `/muse-code/models` uses the same filtered
catalog. Unscoped compatibility callers continue to receive the selected
provider's native model listing.

A key can also be issued as a SHARED credential that fronts several
applications. It owns its own identity and serves every listed application
from ONE secret, resolving to ONE shared principal and ONE shared quota
bucket, so the served applications share that identity's rate and spend
budget rather than getting one each. The shared identity must differ from the
applications it serves, so the shared credential and an application credential
can never claim the same principal. A shared credential is managed
independently: revoking or rotating it does not touch the application
credentials it fronts, and revoking an application credential does not affect
the others sharing the secret. Shared issuance fails closed. The shared
identity must hold its own explicit grants and quota. The listed application
names are descriptive metadata: they do not authenticate or impersonate those
applications, and they do not create separate grant or quota requirements.
Every request uses the shared principal's current grants and quota, intersected
with the key restrictions and bound route target.

    LOCUS_CLIENT_PERMISSIONS="muse-fleet:traffic:use,provider:freeinference,account:freeinference,model:code-fast"
    LOCUS_CLIENT_QUOTAS="muse-fleet:max_concurrent_requests=4"

    curl -sS -X POST http://127.0.0.1:18769/__locus_gateway_client_keys/create \
      -H "X-Locus-Gateway-Status-Key: $LOCUS_STATUS_API_KEY" \
      -H 'Content-Type: application/json' \
      -d '{"name":"muse-fleet","applications":["muse"]}'

The response carries the secret once. It is never persisted and never listed
again.

For two Hermes fleets in the default cooperative mode, give each profile a
different stable UUID in `X-FI-Local-Client`. Keep both profiles pointed at the
same Locus endpoint and provider route. Those values create separate fairness,
queue, and client-accounting buckets. They are caller supplied and do not
authenticate the fleet. If authenticated identity is enabled, configure a
distinct `LOCUS_CLIENT_CREDENTIALS` entry for each fleet and send its secret in
`X-Locus-Gateway-Credential`; Locus uses the configured credential names for
the separate buckets.

Locus binds to loopback and refuses direct non-loopback listeners. For clients
on other machines, keep Locus loopback-only and put a TLS reverse proxy or VPN
in front of it. Use authenticated identity across that boundary; UUID labels
are not credentials. Give each machine/profile its own credential when you
need independent attribution, quota, or revocation, and configure the proxy to
preserve `X-Locus-Gateway-Credential`.

#### Permissions

Per-client grants come from `LOCUS_CLIENT_PERMISSIONS`
(`name:perm,perm;other:perm`). A grant list describes **RESTRICTIONS, not an
allowlist**: a scope family with no grants is unrestricted, and a family is
enforced only when the client holds at least one grant in it. A client granted
only `traffic:use` may therefore use any configured provider, account
(environment), and model. This is the compatibility rule for ordinary
authenticated credentials; dashboard-issued application keys require
explicit provider, account, and model grants and are deny-by-default.

**REPLACE RULE: for an authenticated client, a configured grant list REPLACES
the default permission set — and the default set is just `traffic:use`. If
you configure `LOCUS_CLIENT_PERMISSIONS` for a client, you MUST include
`traffic:use` explicitly, or that client gets 403 on every inference request.**

```bash
# Correct: keep traffic access and pin the client to one environment
LOCUS_CLIENT_PERMISSIONS="ci:traffic:use,account:freeinference"
```

Permission names accepted by the configuration (unknown names fail at
startup): the bare `*` wildcard granting everything; `traffic:use`
(inference traffic); `diagnostics:read`; `credentials:manage`;
`admin:reload`; plus scoped grants under three prefixes (scoped values may be
a wildcard, e.g. `provider:*`):

- `provider:` — the upstream service implementation, e.g. `provider:freeinference`.
- `account:` — the environment (production vs staging), e.g. `account:staging`.
- `model:` — a model alias, e.g. `model:glm-5.3-flash`. Unlike the other
  scoped families, this one names the REQUESTED model, so it IS enforced
  against what the client asks for: the grant is compared against the
  canonical model id first (with a trailing `[decorator]` stripped) and the
  raw requested model second, so an operator may grant either spelling.
  `model:*` covers both.

The `account:` family names the environment, not a billing account: at
request time the gateway compares the grant against the environment selected
by the local path prefix (`freeinference` for the primary `/v1` surface, or a
configured secondary such as `staging` for `/staging/v1/...`). The
`provider:` family accepts either the provider id or that environment name.

**Caveat: per-client permission and quota grants apply to `authenticated`
identities only.** A cooperative identity always receives the default
permission and quota profile, because a self-declared label cannot be trusted
to identify a client. In `cooperative` mode, `LOCUS_CLIENT_PERMISSIONS` and
`LOCUS_CLIENT_QUOTAS` have no effect. To restrict clients, use
`authenticated` mode.

Like the provider and account families, a client holding no `model:` grant is
unrestricted in that family. When the client DOES hold `model:` grants, the
request that names NO model is treated by method:

- `GET`, `HEAD` and `DELETE` are allowed — these are metadata requests such as
  `GET /v1/models`; an absent model is not a denied model there.
- Every OTHER method (POST, PUT, ...) is **denied with 403
  `gateway_forbidden`**. The reason: the body would otherwise be forwarded
  unchanged and the PROVIDER's default model would be used, letting a
  scope-limited client escape its grants by simply omitting the `"model"`
  field. The decision keys on the HTTP METHOD, not on body emptiness — an
  empty POST body is the same bypass.

Because the model lives in the request body, a model-scope denial happens
AFTER the body is read — but still BEFORE admission and before any upstream
contact — so a denied request never occupies an admission slot and costs no
upstream work. The log records a bounded form for long model ids (see
[Bounded log fields](#bounded-log-fields) below), but the upstream still
receives the client's original model value unchanged. The denial is the same
403 `gateway_forbidden` JSON as every other authorization denial.

#### Quotas

Per-client quotas come from `LOCUS_CLIENT_QUOTAS`
(`name:max_requests_per_minute=10;other:max_concurrent_requests=2`). Accepted
keys (unknown keys and negative values fail at startup): integer keys
`max_concurrent_requests`, `max_requests_per_minute`,
`max_input_tokens_per_day`; float keys `max_daily_spend_usd`,
`max_monthly_spend_usd`. Zero or an absent key means unlimited.

Enforcement depends on the quota and active runtime path:

- `max_requests_per_minute` is checked against a 60-second per-identity
  sliding window and returns 429 when exhausted. With shared admission, the
  request is counted once across retries.
- `max_concurrent_requests` tightens the shared per-client admission ceiling
  when `SharedAdmissionBudget` is active. Multi-route generations use shared
  admission; single-route deployments must set `LOCUS_SHARED_ADMISSION=1` to
  use it. Without that budget, the configured global per-client concurrency
  setting applies.
- `max_daily_spend_usd` and `max_monthly_spend_usd` are denied only when
  `LOCUS_BUDGET_MODE=enforce` is active with durable accounting and a valid
  price table. The default `observe` mode records usage but does not enforce
  spend limits.
- `max_input_tokens_per_day` is enforced independently of monetary budget
  mode when `LOCUS_ACCOUNTING_MODE=durable` and every route uses authenticated
  client identity. It counts each physical provider attempt using the larger
  of its request estimate and recorded input usage; an uncertain dispatched
  attempt retains its estimate. Each attempt is assigned to its UTC calendar
  day by dispatch time.
  Missing same-day usage evidence fails closed for that client's quota. This
  limit requires a single accounting process per domain; configure
  `LOCUS_PROCESS_COUNT` accurately so multi-process enforcement is rejected.

Stable security guarantees for per-client limits require
`LOCUS_CLIENT_IDENTITY_MODE=authenticated`. In cooperative mode, client labels
are caller-selected and can be changed to evade identity-based limits.

#### Enforced scopes and reserved permission names

`traffic:use` and the three scope families (`provider:`, `account:`,
`model:`) are enforced at request time, per request, against the selected
destination. Each family is enforced only when the principal holds at least
one grant in it; a family with no grants is unrestricted, not denied. The
exact permission token syntax is `<family>:<value>` (for example
`provider:freeinference`, `account:staging`, `model:glm-5.3-flash`); a scoped
value may be the wildcard `*` (e.g. `provider:*`), and an unknown token fails
at startup.

What each scope is checked against:

- `provider:` — checked against the configured provider id AND the selected
  environment (`gateway/security/identity.py::_authorize_destination`): a grant naming either
  satisfies the check.
- `account:` — checked against the selected environment (production or a
  configured secondary such as `staging`), decided by the local path prefix.
- `model:` — checked against the model the request carries, not against what
  is served: the grant is compared against the canonical model id first
  (with a trailing `[decorator]` stripped) and the raw requested model
  second, so an operator may grant either spelling. `model:*` covers both.

Three permission names are **reserved but not enforced as client grants**:
`diagnostics:read`, `credentials:manage`, and `admin:reload`. They are accepted
for compatibility but do not authorize access to operator controls. Detailed
status, credential management, route changes, and config reload use the
separate `LOCUS_STATUS_API_KEY` credential; dashboard mutations also require
the local dashboard administrator session. Config reload is available only
when `LOCUS_CONFIG_RELOAD` is enabled. The status credential is compared with
`hmac.compare_digest`, and missing or invalid credentials receive 401.
The bare `*` wildcard is NOT in that reserved list: as a
*permission name*, `*` is a FULL grant that is enforced — it satisfies
`traffic:use` and every scope family. A wildcard used as a *scope value*
(e.g. `provider:*`) is honoured within its own family only: `provider:*`
covers every provider, but it does NOT grant `traffic:use`, `account:`, or
`model:` access by itself.

The enforced quota subset is conditional: concurrency depends on shared
admission, spend depends on explicit durable `enforce` mode, and the daily
input-token cap requires durable accounting plus authenticated identity on
every route. Cooperative labels are not stable identities and can evade
per-client limits by changing the label.

#### Bounded internal state

Several internal maps keyed by client-supplied values were previously
unbounded; each is now capped at a fixed constant. Eviction is
least-recently-used, and eviction never discards state that is actively in
use.

- **Principal resolver identities** (`gateway/security/auth.py`,
  `MAX_TRACKED_IDENTITIES = 1024`): the identity-keyed audit entries and
  rate windows (`_audit`, `_rate_windows`) are LRU-bounded. The reason is
  cooperative identity mode: the client label there is caller-controlled, so
  the maps must not grow with attacker-chosen labels. An identity is
  protected from eviction only when evicting it would hand back an ENFORCED
  rate budget — a live window belonging to an operator-configured quota — so
  every identity holding an enforced quota is protected, and the shipped
  configuration never sets a default quota for unconfigured clients.
- **Admission model state** (`gateway/admission.py`,
  `MAX_TRACKED_MODELS = 512`): model-keyed state (limits, success counts,
  token calibration, circuits) is LRU-bounded, as is client-keyed state
  (`MAX_TRACKED_CLIENTS = 1024`). Eviction never discards a live
  reservation, an active cooldown, an active throttle, or a non-CLOSED
  circuit.
- **Admission model state KEY length** (`gateway/admission.py`,
  `MAX_MODEL_KEY_LENGTH = 128`): the model id is client-supplied, and an
  unbounded id was previously retained in memory and in the JSONL log. A
  model id of 128 characters or fewer is used verbatim as the internal state
  key; a longer one becomes `<first 64 characters>#<sha256[:32]>`, so
  distinct long ids can never collide. This affects only INTERNAL STATE
  KEYING — the upstream still receives the client's original model value
  unchanged in the request body.

#### HTTP error semantics

All four errors are emitted as JSON through the single
`X-Content-Type-Options: nosniff`-style client-error path (body shape below).

| Status | JSON `code` | Produced when |
|--------|-------------|---------------|
| 401 | `gateway_authentication_required` | Missing or invalid `X-Locus-Gateway-Credential` in authenticated mode |
| 403 | `gateway_forbidden` | Authenticated but not permitted: missing `traffic:use`, a provider/account scope that does not allow the destination, or a model scope that does not allow the requested model |
| 429 | `gateway_client_quota_exceeded` | Per-minute request quota exhausted |
| 400 | `invalid_client_identity` | A malformed cooperative client label — a client error, NOT a 401; this distinction is an established contract |

Body shape (all fields always present):

```json
{"error": {"type": "invalid_request_error", "code": "<code>", "message": "<detail>"}}
```

#### Outbound header policy (deny by default)

Incoming client headers are NOT copied to the upstream. Only an explicit
allowlist crosses the gateway→upstream boundary. Always stripped: every
`X-Locus-*` header (including `X-Locus-Gateway-Status-Key`, the gateway status
credential, `X-Locus-Gateway-Credential`, and the `X-Locus-Request-Intent` control
header), hop-by-hop headers (`Connection`, `Keep-Alive`,
`Proxy-Authenticate`, `Proxy-Authorization`, `Proxy-Connection`, `TE`,
`Trailer`, `Transfer-Encoding`, `Upgrade`), `Cookie`, and `Host` /
`Content-Length` / `Accept-Encoding` / `Expect` (recomputed by the gateway).

The same rule governs provider metadata (attribution headers such as
`HTTP-Referer` and `X-OpenRouter-Title`): a metadata mapping may add its own
headers but may never claim a gateway-control, authentication, transport-owned,
or cookie header, so it cannot reintroduce a header class the client path
strips.

Clients still using the previous gateway names may send corresponding
`X-FI-*` headers and `/__fi_gateway_*` control paths as compatibility aliases.
New clients should use `X-Locus-*` and `/__locus_gateway_*`. Locus emits only
Locus-prefixed gateway headers.

Crossing the boundary, when the client sends them: `Accept`,
`Accept-Language`, `Accept-Charset`, `Content-Type`, `Content-Encoding`,
`User-Agent`, provider SDK headers (`Anthropic-Version`, `Anthropic-Beta`,
`X-Stainless-*`, `X-Goog-Api-Client`), and request correlation headers
(`X-Request-Id`, `X-Client-Request-Id`, `Idempotency-Key`).

`Authorization` / `X-Api-Key` from the client are preserved ONLY when
`LOCUS_ALLOW_LEGACY_CREDENTIAL_PASSTHROUGH=1` explicitly enables compatibility
passthrough and no gateway-owned upstream key is configured — there they ARE
the upstream credential. Otherwise a missing gateway-owned route key fails
closed before dispatch. When a route key is configured (`LOCUS_API_KEY` or a
per-environment key), the gateway injects
`Authorization: Bearer <managed key>` and the client's auth header does NOT
reach the upstream.

#### Upstream secret redaction

An upstream can echo the credential the gateway sent it — under an arbitrary
header name or inside the response body. Successful content is redacted by
credential value before delivery. Buffered upstream error responses are
normalized to status and failure category; their free-text bodies and
diagnostic headers are withheld, except for a bounded numeric `Retry-After`.

**What is redacted** (value-based, not name-based):

- the managed upstream credential the request actually used (`LOCUS_API_KEY`
  or the per-environment key);
- in pass-through mode (no managed key configured), the client's own
  `Authorization` / `X-Api-Key` values AND their scheme-stripped credential
  part (an upstream commonly echoes the bare token without the `Bearer `
  prefix);
- as defence in depth, every configured client credential secret and the
  status API key.

**Where**: successful buffered and streamed responses pass through
value-based redaction before downstream delivery. Error responses use the
normalized contract above. Log error fields are reduced to known categories;
unclassified upstream text is not retained.

**Direction**: redaction is DOWNSTREAM-ONLY. What is sent upstream is never
modified; the upstream always receives the real credential.

**Headers**: successful response headers that carry a secret keep their NAME
and shape — only the secret substring is replaced with `[redacted]` (e.g.
`Bearer [redacted]`). Error responses retain only JSON content type and a
bounded numeric `Retry-After` value.

**Bodies**: response bodies are redacted with a sliding window, so a secret
split across two chunks of the same response is still caught. The carry is
adaptive (not a fixed window) so event-aligned SSE frames are not split,
because the gateway classifies SSE terminal events per chunk. A secret split
across two SEPARATE SSE events is not contiguous in the byte stream and
therefore cannot be caught by byte-level redaction — that is a plain
limitation.

**Minimum length**: secrets shorter than `MIN_REDACTABLE_SECRET_LENGTH` =
**8** characters (`gateway/security/secrets.py`) are not redacted. A
one-character secret would match everywhere and corrupt every response, and
value-based redaction exists to stop an upstream echoing a whole credential,
not to scrub fragments.

**Framing**: length-changing redaction is framing-safe because the gateway
always sends `Transfer-Encoding: chunked` downstream and never forwards an
upstream `Content-Length`.

#### Byte accounting fields

The JSONL log carries two INDEPENDENT byte counters for each request:

- `upstream_bytes` — what the upstream actually sent, measured on the RAW
  upstream body iterator (`counting_body_iter` in `gateway/runtime/entrypoint.py`) BEFORE
  secret redaction changes byte lengths.
- `downstream_bytes` — what was actually committed to the client, measured at
  the downstream send path.

These counters legitimately diverge and are never assumed equal. Examples:
a suppressed 429 body (upstream sent bytes, nothing committed downstream),
or a mid-stream client disconnect (upstream kept sending, downstream stopped).
Redaction itself can also change lengths: a response carrying a secret is
redacted between the two measurement points, so `downstream_bytes` reflects
the redacted bytes actually shipped. Treat them as two separate measurements
of two different boundaries, not as aliases.

#### Audit log fields

The JSONL request log now carries `credential_id` — the first 12 hex
characters of the SHA-256 fingerprint of the credential secret, so it is
non-reversible and changes when the secret is rotated (credential-version
auditing) — plus `client_identity_mode` (`cooperative` or `authenticated`),
empty for cooperative identities. The secret itself is never logged.

#### Bounded log fields

The JSONL log's `endpoint`, `model` and `resolved_model` fields are
BOUNDED (`MAX_LOG_FIELD_LENGTH = 128`, prefix length 64, in
`gateway/observability/logentry.py`): a value of at most 128 characters is written VERBATIM —
every realistic model name and path is unchanged — while a longer value
becomes `<first 64 characters>#<sha256 hex[:32]>` (97 characters). This is
the same convention the admission controller uses for its bounded
model-state key, so there is one rule in the codebase.

The reason: previously a single request naming a 1 MiB model id produced a
2,100,954-byte log line (the id was stored twice, as `model` and
`resolved_model`) — a client-controlled disk-amplification vector.

The bound applies to the LOG ONLY. Routing, admission keying, the upstream
request body and response headers all use the original value — the upstream
still receives the client's original model unchanged.

#### Upstream Set-Cookie stripping

Upstream `Set-Cookie` (and `Set-Cookie2`) response headers are NOT forwarded
to the client: an upstream must not be able to drop cookies into the
client's origin. Other upstream headers (`content-type`, `retry-after`,
`x-request-id`) still flow unchanged.

#### Migrating an existing deployment

`cooperative` mode is unchanged and remains the default, so an existing
deployment needs no change. Switching to `authenticated` mode requires
setting `LOCUS_CLIENT_CREDENTIALS` (a missing credential set fails at
startup, never at first request) and re-pointing clients at the gateway
credential header `X-Locus-Gateway-Credential`.

## Credential manager

`gateway/credentials/` implements a versioned credential manager
(`gateway/credentials/manager.py::CredentialManager`). A provider account can
hold MULTIPLE credential records; each credential has an immutable
`credential_id` and immutable integer versions
(`gateway/credentials/store.py::CredentialRecord`, with `_IMMUTABLE_FIELDS`).

The lifecycle is register → stage → validate → promote → retire:

1. `register` creates a new credential lineage with its first version.
2. `stage_candidate` adds a replacement version without disturbing the live
   assignment.
3. An optional provider adapter (`gateway/credentials/providers.py`)
   validates the staged candidate against the provider's own
   credential-validation API when it supports that.
4. `promote` / `activate` atomically makes the validated version the one
   assigned to new requests; the old version is retired. A restart is not
   required, and in-flight requests keep the credential version they were
   assigned (`acquire` / `release` / `inflight_count` track in-flight
   ownership).
5. `revoke`, `quarantine`, `expire`, and `purge` remove versions from
   selection. `gateway/credentials/rotation.py::RotationTransaction` wraps the
   stage/validate/promote/retire sequence as one transaction.

Guarantees:

- No cross-provider or cross-account fallback: a credential is selected only
  for the provider and account it was registered under.
- Revoked, quarantined, or expired versions are never newly selected
  (`gateway/credentials/store.py` status vocabulary: `active`, `inactive`,
  `revoked`, `quarantined`, `expired`; only `active` is assignable).
- Promotion is monotonic within one credential lineage. If a newer version
  becomes active while an older candidate is being validated, the stale
  candidate stays inactive and the rotation reports failure instead of
  replacing the newer key.
- A retry after a pre-promotion restart reuses the exact latest inactive
  candidate for the same provider/account and secret. An already-active value
  is otherwise a no-op; an explicit retry resumes only recorded promotion,
  drain, or deferred states whose provider call has not begun. If interruption
  occurs after a provider revocation
  may have been sent, Locus does not replay that uncertain side effect. A
  secret-free operation record is written before the provider call and remains
  visible as requiring reconciliation in authenticated credential status and
  the dashboard until its outcome is known. The dashboard reconciliation
  action records an operator's external check; it does not call the provider
  or retry the uncertain operation.
- A completed rotation reports provider-side revocation as `verified`,
  `failed`, `deferred`, `unsupported`, or `not_applicable` in the authenticated
  operator response and dashboard. An interrupted revocation is shown as
  `reconciliation_required`, is never labeled verified, and is never replayed
  automatically.
- Expiration is detected from the record's expiry time
  (`CredentialRecord.is_expired`); a confirmed upstream auth failure moves the
  version to `quarantined`.
- Secrets are wrapped in `SecretValue` (`__str__`/`__repr__` redact by
  design), so secrets never appear in status output, logs, exports, or
  exception messages.

Secret-store backends, in auto-selection order
(`gateway/credentials/store.py::open_credential_store` with
`secret_backend="auto"`):

1. OS keyring (`KeyringSecretStore`);
2. Fernet-encrypted file store (`EncryptedFileSecretStore`, master key from
   the `LOCUS_CREDENTIALS_MASTER_KEY` environment variable or the
   keyring entry `locus-credentials` / `master-key`; an existing
   `fi-gateway-credentials` entry is read as a migration fallback);
3. an opt-in plaintext file at mode `0600` (`PlaintextSecretStore`), refused
   unless explicitly enabled via `allow_plaintext=True` or the
   `LOCUS_ALLOW_PLAINTEXT_SECRETS` environment variable, and never part
   of the auto-selection order. It is a clearly-labelled last resort.

The SQLite metadata store (`SqliteMetadataStore`, `credentials.sqlite3`)
holds METADATA ONLY: credential records, versions, statuses, and audit
events. It never holds plaintext provider keys.

> Integration status: **wired into the live request path, opt-in.**
> `LOCUS_CREDENTIAL_MANAGER=1` enables managed credential selection;
> `LOCUS_OPERATIONAL_VIEWS=1` enables operational views and the
> readiness service. Restart the service after changing either startup
> setting. With the manager disabled, the existing environment-variable
> credential path remains active. With the manager enabled, selection is
> restricted to the exact `(provider, account)` pair and excludes revoked,
> quarantined, or expired versions. A selected record is held for the logical
> request and released during settlement, so an in-flight stream stays pinned
> to its credential version across rotation. The same key value cannot be
> registered under a different provider/account identity unless that exact
> pair is explicitly listed in `LOCUS_SHARED_CREDENTIAL_POLICY`; same-identity
> rotation versions remain allowed.

> **Credential ownership:** if the manager has no active record for the
> selected provider/account, requests fail closed unless the operator
> explicitly enables `LOCUS_ALLOW_LEGACY_CREDENTIAL_PASSTHROUGH=1`. That
> compatibility switch permits caller-supplied keys and cannot prove that a
> pass-through key belongs to the configured provider account.

### SeqPass recipient

The gateway can receive API-key handoffs through a local Unix-domain socket.
This uses the same live `CredentialManager` as request routing, so a handoff
is active immediately and survives gateway restarts. No HTTP endpoint accepts
provider credentials.

Enable the durable credential manager and recipient socket under the gateway
service identity:

```bash
export LOCUS_CREDENTIAL_MANAGER=1
export LOCUS_CREDENTIAL_STORE_DIR=/var/lib/fi-gateway/credentials
export LOCUS_CREDENTIAL_SECRET_BACKEND=keyring
export LOCUS_CREDENTIAL_SOCKET=/run/fi-gateway/credentials.sock
export LOCUS_CREDENTIAL_UIDS=3002
```

The store directory is private (mode `0700`); SQLite metadata and encrypted
files are owner-only. `auto` prefers the OS keyring and then the existing
encrypted-file backend. Plaintext storage is refused. The socket is mode
`0600`; run the SeqPass recipient (ticket redemption or capsule import) as a
gateway service UID listed in `LOCUS_CREDENTIAL_UIDS`. The peer UID is checked
using kernel-provided Unix socket credentials before any request body is read.
Create the socket parent directory first and keep it writable only by the
gateway service.

For recipient-pull delivery, the gateway service also needs access to the
SeqPass recipient-only socket. Use a dedicated group, keep agent UIDs out of
it, and pass that group to the SeqPass broker (`--recipient-group`):

```bash
groupadd --system seqpass-recipients
usermod -aG seqpass-recipients fi-gateway
# Configure the broker with:
# --recipient-socket /run/seqpass/recipient/broker.sock
# --recipient-uid 3002 --recipient-group seqpass-recipients
```

Restart the gateway service after changing group membership. The gateway UID
must be pinned in SeqPass as the destination's `--expect-uid`, be the only UID
used by the recipient command, and appear in `LOCUS_CREDENTIAL_UIDS`.

Register the SeqPass destination with the exact gateway provider and route
account. Provider is the configured upstream adapter ID; account is the
gateway environment name (`freeinference`, `staging`, and so on):

```text
--app fi-gateway --app-provider openrouter --account staging --slot api_key \
--update-method fi-gateway-credential-manager-v1
```

The recipient-local `seqpass recipient capsule register` command also pins
`--fi-gateway-socket /run/fi-gateway/credentials.sock`. The gateway rotates
the active version for the exact provider/account pair, retains in-flight
version leases, and returns only secret-free metadata. Re-import of the
currently active key is idempotent; reconciliation compares the active value
inside the gateway without returning it.

For a reachable local gateway, use recipient-pull tickets so the courier only
handles a one-use locator:

```bash
# On the SeqPass admin socket, register the exact gateway account and source.
seqpass admin add-dest --name gateway-staging \
  --type recipient-socket --endpoint /run/seqpass/recipient/broker.sock \
  --handoff-mode recipient-pull --expect-uid 3002 \
  --app fi-gateway --app-provider openrouter --account staging --slot api_key \
  --update-method fi-gateway-credential-manager-v1 \
  --source-ref openrouter/main --source-revision 1

# After the normal transfer request is approved, the courier receives only
# the ticket ID and nonce, then forwards them to the gateway service identity.
seqpass agent handoff issue --op-id <approved-operation-id>
sudo -u fi-gateway seqpass recipient handoff \
  --ticket <ticket-id> --nonce <ticket-nonce> \
  --journal /var/lib/fi-gateway/seqpass-journal \
  --broker-socket /run/seqpass/recipient/broker.sock \
  --fi-gateway-socket /run/fi-gateway/credentials.sock
```

The broker's recipient socket must allow UID `3002` (`--recipient-uid 3002`),
and the gateway socket must allow the same UID (`LOCUS_CREDENTIAL_UIDS=3002`).
The gateway service account needs access to the SeqPass recipient socket but
not the agent or admin socket. The journal directory must be private to that
recipient identity. Ticket redemption rechecks current authorization before
releasing the source credential; the gateway applies it to the registered
provider/account and SeqPass records completion after gateway readback.

The cross-repository wire test can be run from this checkout with
`SEQPASS_REPO=/path/to/seqpass python3 -m pytest -q test_gateway_credentials_recipient.py -k actual_seqpass`.
It uses a synthetic key and verifies that SeqPass's Go adapter applies and
reconciles against this gateway's Python recipient.

## Provider adapters

`gateway/providers/` implements one adapter per upstream protocol
(`gateway/providers/base.py::ProviderAdapter`): `freeinference.py`,
`openai.py`, `openai_compatible.py` (configurable base for OpenAI-compatible
services), `anthropic.py`, `ollama.py`, and `llama_cpp.py`, with
`registry.py` mapping names to adapters
(`select_adapter_for_request`). Each adapter owns:

- its auth scheme (`gateway/providers/base.py::AuthScheme`): `bearer`
  (`Authorization: Bearer <secret>`), `x-api-key` (`x-api-key: <secret>`),
  or `none` (local engines send no auth header). FreeInference uses `bearer`;
  Anthropic uses `x-api-key`; Ollama and llama.cpp use `none`.
- its stream terminal-event vocabulary, mapped into the one internal
  `StreamEventKind` vocabulary (`text_delta`, `tool_call_delta`,
  `reasoning_delta`, `usage`, `terminal`, `error`);
- error normalization into the one `ProviderErrorKind` taxonomy (`auth_failure`,
  `rate_limited`, `quota_exhausted`, `overload`, `invalid_request`,
  `upstream_outage`, `protocol_violation`, `capability_error`, `edge_rejection`,
  `unknown`);
- usage extraction (provider-reported tokens, with `UsageProvenance`
  `reported` vs `estimated`);
- its capability surface (`ProviderCapabilities`).

The refusal rule: a feature an adapter cannot preserve is REFUSED with an
explicit capability error
(`gateway/providers/base.py::AdapterCapabilitiesError`), never silently
degraded. The gate is `check_feature_request(capabilities, request)`, which
inspects both the structured request mirror (tools, response_format,
reasoning, streaming, multimodal image content) and the RAW payload, so a
feature requested only through a near-native body key (`tools`,
`functions`, `json_schema`, `reasoning`) is caught too.

> Integration status: **wired into the live request path, opt-in.** The handler
> attribute `GatewayHandler.provider_adapter` (default `None`) selects the
> adapter for the request. The adapter owns the outbound authentication scheme
> (`bearer`, `x-api-key` or `none`), so the allowlisted header builder receives
> the provider's scheme instead of a hard-coded `Bearer`; with no adapter
> configured the outbound header set is unchanged byte for byte. The adapter
> also owns the SSE terminal-event vocabulary via
> `GatewayHandler.adapter_terminal_detection`: the raw response bytes still
> reach the client exactly as before, but the terminal DECISION is delegated to
> `adapter.terminal_result`, so the runaway-guard terminal-stub suppression
> still sees the exact frame it suppresses.
>
> Operator switch: `LOCUS_PROVIDER_ADAPTER` names the adapter to bind, looked
> up through `gateway/providers/registry.py`. Unset or empty, the adapter stays
> `None` and adapter-owned terminal detection stays off, so the gateway is
> byte-for-byte unchanged. A known name binds the registry adapter and turns
> terminal detection on only when that adapter carries its own
> `terminal_result` vocabulary. An unknown name is rejected at startup with a
> usage error: the gateway never silently falls back to a default adapter.
>

### Dashboard provider-key entry

Agents should continue to use SeqPass for provider-key handoffs. Operators can
enter or rotate a key from the dashboard through the Chromium native-messaging
bridge. The extension sends the key to a local native host, which forwards it
to `LOCUS_CREDENTIAL_SOCKET`; the dashboard's HTTP server never receives the
key. The browser/native-host user must be listed in `LOCUS_CREDENTIAL_UIDS`
and able to connect to that socket.

1. In Chromium, enable developer mode at `chrome://extensions` and load the
   unpacked extension from `ops/browser_credential_bridge`.
2. Copy the extension ID shown on that page.
3. Install the native-host registration, pointing it at the gateway socket:

   ```bash
   locus-install-credential-bridge \
     --browser chromium \
     --extension-id <extension-id> \
     --socket "$LOCUS_CREDENTIAL_SOCKET"
   ```

4. Reload the extension and dashboard. The provider-key form checks the bridge
   before sending a key. A timed-out handoff has an unknown outcome; inspect
   the credential inventory before retrying.

### OpenRouter and NVIDIA NIM adapters

Two additional OpenAI-compatible adapters ship in `gateway/providers/`:

- **`openrouter.py`** (`OpenRouterAdapter`) — OpenRouter's chat-completions
  surface. Base URL `https://openrouter.ai/api/v1` (EU in-region for
  Business/Enterprise: `https://eu.openrouter.ai/api/v1`); the adapter
  normalizes any base (bare host, host+`/api`, or host+`/api/v1`) onto the
  versioned base, with `POST <base>/chat/completions` and `GET <base>/models`.
  Auth: `Authorization: Bearer <key>` (`LOCUS_OPENROUTER_API_KEY` for an
  environment named `openrouter`). OPTIONAL leaderboard attribution headers
  `HTTP-Referer` and `X-OpenRouter-Title` are read ONLY from the adapter
  configuration via `LOCUS_OPENROUTER_HTTP_REFERER` and
  `LOCUS_OPENROUTER_TITLE` — a client can never assert its own leaderboard
  identity, and an empty config value means the header is not sent at all.
- **`nvidia_nim.py`** (`NvidiaNimAdapter`) — NVIDIA NIM's OpenAI-compatible
  surface (base `https://integrate.api.nvidia.com/v1`, bearer auth via
  `LOCUS_NIM_API_KEY` for an environment named `nim`).

Hosted aggregator gateways ship in **`aggregators.py`**. Most use the shared
OpenAI-compatible chat implementation with owned `/v1` URL composition and
Bearer auth. OpenCode uses the current Console profile and selects its
OpenAI Chat, OpenAI Embeddings, OpenAI Responses, OpenAI Decisions, System One,
Anthropic Messages, Gemini, or model-list endpoint from the inbound protocol.
The gateway routes `/v1/decisions` and `/v1/systemone` only to OpenCode Go/Zen;
both use generation accounting and reject streaming. Embeddings are available on
the current Console profile, are non-streaming, and use generation accounting;
the explicit legacy Zen profile does not advertise them. Gemini is routed only
to Go/Zen; its path model and stream operation are checked before admission
and body fields cannot override them. Go and Zen keep
distinct provider/account identities;
Go requests carry a caller/account-scoped `x-opencode-session` value that is
stable across requests when the harness supplies session metadata. Go text
generation without valid session metadata fails before dispatch;
embeddings, System One, and OpenAI Decisions do not require a session header.
OpenCode's
reported charge, list cost, billing source, estimate marker, and Go allowance
are stored separately from Locus's price-table cost. Explicit legacy Zen base
URLs remain supported. In the dashboard, provider setup offers `opencode_go`
and `opencode_zen` as separate managed identities and passes the key through
the local credential bridge. The model inventory is fetched only after an
operator click; it displays only supported protocol names, disables unsupported
model types, and registers selected compatible IDs into the TOML source with
generation and source-digest checks. Catalog visibility confirms list access,
not model entitlement. The operator dashboard's session-gated
`GET /api/opencode-go/usage` reads the account's rolling, weekly, and monthly
Go entitlement meters through the active managed Go credential and gateway
status credential. When more than one Go account is configured, the snapshot
reports the available account names and requires an explicit `?account=`
choice;
the route never falls back to Zen or an application key. It is a manual
operator read, not part of inference dispatch or request accounting.

- `opencode_zen` (`https://opencode.ai/inference`), `opencode_go`
  (`https://opencode.ai/inference/go`), `kilo`
  (`https://ai-gateway.kilo.ai/api/v1`), `cline`
  (`https://api.cline.bot/api/v1`, sends `X-Response-Format: openai`),
  `gemini` (`https://generativelanguage.googleapis.com/v1beta/openai`),
  `bedrock` (`https://bedrock-runtime.us-east-1.amazonaws.com/openai/v1`;
  region comes from the target base, `GET /models` is not implemented
  upstream), `groq` (`https://api.groq.com/openai/v1`), `cerebras`
  (`https://api.cerebras.ai/v1`), `together`
  (`https://api.together.ai/v1`), `fireworks`
  (`https://api.fireworks.ai/inference/v1`), `deepinfra`
  (`https://api.deepinfra.com/v1/openai`), `mistral`
  (`https://api.mistral.ai/v1`), `xai` (`https://api.x.ai/v1`),
  `huggingface` (`https://router.huggingface.co/v1`), `sambanova`
  (`https://api.sambanova.ai/v1`), `cloudflare`
  (`https://api.cloudflare.com/client/v4/accounts/{account_id}/ai/v1`;
  the account id comes from the target base), `github_models`
  (`https://models.github.ai/inference`), `deepseek`
  (`https://api.deepseek.com/v1`), `zai` (`https://api.z.ai/api/paas/v4`),
  `moonshot` (`https://api.moonshot.ai/v1`), `alibaba`
  (`https://dashscope.aliyuncs.com/compatible-mode/v1`).

Each registers in `gateway/providers/registry.py` under its canonical name
with aliases (for example `zen`, `opencode`, `google`, `hf`, `grok`,
`workers_ai`, `dashscope`). To route an environment to one of them, bind it
with `LOCUS_ENVIRONMENT_PROVIDERS` and `LOCUS_UPSTREAMS` as below; the
target `base_url` always wins over the adapter default, so a non-default
region/account/endpoint needs no code change.

Both adapters register in `gateway/providers/registry.py` (names
`openrouter` and `nvidia_nim`, with aliases `open_router`, `nim`,
`nvidia-nim`, `nvidia`). To route an environment to one of them, bind it
with `LOCUS_ENVIRONMENT_PROVIDERS` — a comma-separated
`name=provider` table, e.g.:

```
LOCUS_UPSTREAMS=openrouter=https://openrouter.ai/api
LOCUS_ENVIRONMENT_PROVIDERS=freeinference=freeinference,openrouter=openrouter
```

When the binding table is non-empty it must be COMPLETE: every configured
environment (including the primary one) must be mapped, or startup fails —
a half-mapped deployment would silently bill an environment's requests to
the primary provider identity.

The bundled launcher assigns the FreeInference staging endpoint its own
provider identity, `freeinference_staging`, and its own
`LOCUS_STAGING_API_KEY`. It uses the FreeInference protocol adapter, but keeps
provider health, limits, routing evidence, and account selection separate
from production `freeinference`. Requests select staging only through the
`/staging/v1/...` path; `/v1/...` always selects production. A client label or
model name does not select staging.

The Jev Decisions route similarly uses the `openrouter_jev` provider identity
and `LOCUS_JEV_API_KEY`; it shares OpenRouter's protocol implementation while
keeping provider-scoped policy and health separate from the general
`openrouter` route. Every route in the bundled launcher has its own provider
identity, even when two routes use the same adapter implementation.

## Model registry, aliases and routing

`gateway/models/` (`registry.py::ModelRegistry`, `aliases.py::AliasTable`,
`capabilities.py::ModelCapabilities`) and `gateway/router/`
(`resolver.py::Router`, `policy.py::RouteTarget`, `fallback.py`) keep five
identities distinct: provider (the service implementation), account (the
environment that owns the upstream credential and rate-limit budget),
credential (a reference to one upstream key generation, never a secret),
model (the upstream model id), and route.

A stable alias (`AliasTable.resolve`) maps a client-facing name to a
canonical model id. A `ModelSpec` may declare an `equivalent_group` /
`model_family`.

The hard rule: an explicit model request is NEVER silently substituted.
`gateway/router/fallback.py::conservative_fallback` only returns a fallback
to a target the operator explicitly permitted (`permitted_fallbacks`) or to a
model in the same declared `equivalent_group`; otherwise it refuses
(`FallbackDeniedError`) rather than substitute. The live execution resolver
calls `Router.resolve_with_fallback`, which records rejection reasons and
applies only configured equivalent fallback rules. Alias candidates are
ordered by `preferred_targets`; configured credential health removes
exhausted or auth-failed targets before admission. Once a request is
dispatched, its executable target remains pinned across retries so accounting
and credential ownership cannot drift mid-request.

> Integration status: **wired into the live request path, opt-in.** The handler
> attribute `GatewayHandler.model_router` is `None` by default, so the live
> gateway keeps resolving routes through `gateway.config.resolve_route` /
> `RouteContext` exactly as before. When a router IS configured it resolves
> the requested model. In `strict` mode an explicit model that the router
> does not resolve fails loudly (404 unknown, 403 not permitted, 422
> requirement mismatch, 503 only for temporary health failures): the gateway
> never silently substitutes a different model. In `provider_passthrough`
> mode an undeclared, non-alias model id instead binds to its selected,
> authorized inbound provider after the same authorization, adapter
> capability, schema, and (downstream) budget/credential/admission checks.

The pre-dispatch input guard defaults to `observe`. In `enforce` mode it
rejects an estimate above the effective hard limit before admission and
provider dispatch; it never rewrites or truncates the body. The conservative
serialized-body estimate includes a 2× uncertainty margin, so configure the
limit for that estimate rather than treating it as tokenizer output. Limit
precedence is authenticated client quota (`max_input_tokens_per_request`),
selected model capability metadata (`input_token_hard_limit`), then the global
`LOCUS_INPUT_HARD_LIMIT_TOKENS`. Model metadata may also declare
`input_token_warn_limit`. A request that declares `max_tokens`,
`max_completion_tokens`, or `max_output_tokens` is checked against prompt
upper bound plus reserved output. Unknown context windows stay eligible for
compatibility but are explicitly recorded as `unknown` capacity.

Accounting keeps conservative admission weight separate from the calibrated
input estimate used for provisional cost and provider-reported usage used for
settlement. Estimated request cost is only available when pricing and bounded
input/output evidence permit it. Cost thresholds and repeated-context
signals are investigative; they do not suppress requests.

## Request lifecycle

`gateway/lifecycle.py` implements a deterministic state machine per logical
request (`RequestState`):

```
RECEIVED → AUTHORIZED → ROUTED → QUEUED → ADMITTED → DISPATCHED
        → RESPONSE_STARTED → COMPLETED
```

Terminal states: `COMPLETED`, `REJECTED`, `CANCELLED`, `FAILED`, and
`UNCERTAIN`. The transition table (`LEGAL_TRANSITIONS`) rejects illegal
transitions (`IllegalTransition`), recording a terminal state twice
(`TerminalAlreadyRecorded`), replaying committed output (`ReplayBlocked`), and
changing a pinned selection (`SelectionPinned`).

- Retries are PHYSICAL attempts under ONE logical request
  (`LogicalRequest.begin_attempt` / `PhysicalAttempt`); the logical request
  stays in `DISPATCHED` between attempts.
- No automatic replay after client-visible output is committed:
  `LogicalRequest.commit_output` pins the request so a retry can never resend
  a body the client already saw (`ReplayBlocked`).
- An unknown execution outcome (sent, but never observed) is recorded as
  `UNCERTAIN` (`ExecutionOutcome.UNKNOWN`, `mark_transport_unknown`), never
  silently treated as success or failure.

> Integration status: **wired into the live request path and enabled by
> default.** `lifecycle_v2` defaults to true. Setting
> `LOCUS_LEGACY_UNKNOWN_RETRY=1` or `LOCUS_LIFECYCLE_V2=false` explicitly opts
> into the compatibility path, which can replay an unknown execution outcome
> and carries double-execution risk. In the default path, unknown execution is
> recorded as `UNCERTAIN`; a generic HTTP 429 is included because status alone
> does not prove non-execution. Positively proven pre-dispatch failures may be
> retried within the configured attempt and time budgets.

## Hierarchical admission

`gateway/admission.py::SharedAdmissionBudget` implements hierarchical
admission: gateway-wide → per-provider → per-client → per-account →
per-credential → per-model/route. One `SharedAdmissionBudget` instance is
shared across every environment's controller, so two environments each
configured for eight requests can no longer collectively admit more than
eight.

Enforcement per level, as reported truthfully by
`SharedAdmissionBudget.snapshot()["hierarchy_levels"]`:

- `gateway_wide`: enforced.
- `provider`: enforced when configured in `LOCUS_PROVIDER_LIMITS`; tracked
  otherwise.
- `client`: enforced.
- `account`: represented; enforced when a `max_concurrent_requests` quota
  names the account in client quotas, tracked (atomically reserved/released,
  not independently limited) otherwise.
- `credential`: enforced for the selected credential identity; rotated
  versions share the same concurrency scope.
- `model_route`: tracked; enforced per-model ceilings remain in
  `AdmissionController`.

Bounded model-state cardinality AND key length
(`gateway/admission.py` constants):

| Constant | Value | Bounds |
|----------|-------|--------|
| `MAX_BUDGET_TRACKED_CLIENTS` | 1024 | client-keyed state entries |
| `MAX_BUDGET_TRACKED_PROVIDERS` | 64 | provider-keyed state entries |
| `MAX_BUDGET_TRACKED_ACCOUNTS` | 256 | account-keyed state entries |
| `MAX_BUDGET_TRACKED_MODELS` | 512 | model-keyed state entries |
| `MAX_BUDGET_CLIENT_KEY_LENGTH` | 128 | client identity key length (longer keys are hashed) |

> Integration status: **wired into the live request path.** Multi-route
> generations automatically share one `SharedAdmissionBudget`, so two
> environments configured for eight requests can no longer collectively admit
> more than eight. `LOCUS_SHARED_ADMISSION=1` also enables the shared budget in
> a single-route deployment. A single route without that setting keeps its
> existing per-controller behavior. With multiple provider identities, the
> shared policy reserves at least one gateway slot for each other provider by
> deriving a ceiling of `global_limit - (provider_count - 1)`; an explicit
> lower `LOCUS_PROVIDER_LIMITS` value tightens that provider's ceiling.

## Usage, cost and budgets

`gateway/accounting/` (`usage.py`, `pricing.py`, `budgets.py`, `ledger.py`):

- `normalize_usage` (`usage.py`) produces a `UsageObservation` with
  provenance: each token count is `reported` (provider-reported) or
  `estimated` (gateway-estimated), with cached input distinguished into
  cache-read and cache-write categories.
- `compute_cost` / `observation_cost` (`pricing.py`) compute actual cost from
  reported tokens and estimated cost otherwise. Pricing is versioned per
  provider (`PriceTable`, `PriceVersion`); an unrecognized model resolves to
  `NoPrice` and never inherits an unrelated model's price.
- `BudgetGuard` (`budgets.py`) enforces daily and monthly spend limits
  (`BudgetPeriod`) and per-client budgets (`BudgetGuard.client_daily` /
  `client_monthly`) against the `SpendLedger` (`ledger.py`).

> Integration status: **wired into the live request path.** Before dispatch,
> `runtime/http_budget.py` builds an estimated usage observation and reserves
> bounded spend exposure. In `observe` mode the accounting service records
> usage without denial. `enforce` mode denies unpriced or unbounded spend and
> requires a durable ledger, configured spend limit, valid pricing, and one
> gateway process per accounting domain. Provider-reported and estimated
> usage remain distinct. The per-client `max_input_tokens_per_day` quota is
> enforced by the same accounting service independently of monetary budget
> mode, but requires durable storage and authenticated identity on every
> route. It counts physical attempts conservatively and retains uncertain
> dispatch estimates.

## Configuration file and hot reload

`gateway/config.py` (extended in this phase) adds
`build_config_from_file`, `load_initial_config`, `ConfigManager`,
`ConfigSnapshot`, `ConfigValidationError`, `ConfigFileError`,
`validate_secret_reference`, and `resolve_secret_reference`.

The config file format supported by `build_config_from_file` is TOML
(stdlib `tomllib`) with these tables:

- `[gateway]` and `[policies]` — scalar keys matching `GatewayConfig` field
  names, coerced fail-closed to the field type;
- `[[providers]]` — `name` (unique) and `url`;
- `[[accounts]]` — `name` (unique) and `upstream` (secondary environments);
- `[[models]]` — `id` (unique) and `provider` (must reference a declared
  provider);
- `[routing]` — optional `preferred_targets`, `permitted_fallbacks`,
  `required_features`, `context_tokens`, `max_cost_budget`, and
  `routing_mode` (`provider_routes` or `unified`, default `provider_routes`),
  `direct_model_mode` (`strict` or `provider_passthrough`, default
  `strict`, environment `LOCUS_DIRECT_MODEL_MODE`); model references must
  name declared model ids. In
  `provider_passthrough` mode an explicitly requested model that is
  neither a declared alias nor a declared model id binds to its
  selected, authorized inbound provider without a `[[models]]` entry;
  `strict` keeps registry-only resolution. The mode is explicit only,
  never inferred from registry population.
- `[secrets]` — name = reference string.

Unknown tables and unknown keys are rejected loudly. Precedence: a key
present in the file OVERRIDES the environment; keys absent from the file fall
back to `LOCUS_*` environment variables and their defaults, so a deployment
with no config file behaves exactly as before.

Secret fields hold REFERENCES, never literal values. The accepted schemes
(`SECRET_REFERENCE_SCHEMES`) are `env:NAME` (also spelled `ref:NAME`, both
read `os.environ[NAME]`) and `file:/path` (reads the first line of the file,
trimmed). A bare literal value is rejected by
`validate_secret_reference` before it can be stored or echoed by an error,
log line, or status output; `resolve_secret_reference` resolves the reference
at load time.

Configuration is validated as a complete candidate snapshot
(`ConfigSnapshot`) and installed atomically by `ConfigManager`. An invalid
reload raises (`ConfigValidationError` / `ConfigFileError`) and leaves the
previous valid generation active.

> Integration status: **wired into the live request path, opt-in.** The handler
> attribute `GatewayHandler.config_manager` (default `None`) installs a
> validated candidate snapshot atomically, and each accepted request pins ONE
> generation for its whole lifetime, so an in-flight request never mixes
> configuration generations. The opt-in switch `LOCUS_CONFIG_RELOAD` enables the
> authenticated administrative action `POST /__locus_gateway_reload` (401 without the
> status credential, 400 with a rejected candidate that leaves the previous valid
> generation active and unchanged, 200 with the new generation on success) and a
> `SIGHUP` handler that reloads the same way. `gateway/runtime/entrypoint.py` builds its configuration
> through `gateway.config`, and `load_initial_config` supports a config file path;
> `ConfigManager` reload is exercised by `test_gateway_config_reload.py` and by the
> Phase 2-5 integration tests.
>
> The status endpoint's authentication gate follows the ACTIVE generation, not
> the startup one. The gate is enforced when EITHER an admission controller's
> configuration OR the active generation is in `authenticated` identity mode, so
> an administrative reload that switches a cooperative gateway to authenticated
> mode gates the status endpoint from that point on instead of leaving it
> ungated until the next restart. Including the active generation in that set
> can only make the gate MORE restrictive, never less, and the credential it
> compares against is the active generation's status key.

## Operational views

`gateway/observability/` (`views.py::OperationalViews`, `audit.py`,
`health.py`, `redaction.py`) exposes seven operational views:
`provider_health`, `credential_status`, `route_capacity`, `client_usage`,
`active_streams`, `errors`, and `cost` (`OperationalViews.snapshot()`).
`client_usage` is visible per client only: the snapshot exposes ONE client's
own usage, never another client's.

The durable audit log (`gateway/observability/audit.py::OperationalAuditLog`)
records three first-class categories:

- `configuration.change`
- `credential.rotation`
- `access_policy.update`

Health distinguishes process LIVENESS from serving READINESS
(`gateway/observability/health.py`): a process that is alive but unable to
serve is not reported ready, and an optional provider failing degrades that
provider's route, not the whole gateway.

> Integration status: **wired into the live request path, opt-in.** The handler
> attribute `GatewayHandler.operational_views` (default `None`) is fed by the
> live request path, so provider health, credential status, route capacity,
> client usage, active streams, errors and cost are recorded as requests are
> served, and the status endpoint carries the snapshot under
> `operational_views`. `GatewayHandler.health_service` exposes two DISTINCT
> probes: `/__locus_gateway_liveness` (process liveness) and
> `/__locus_gateway_readiness` (serving readiness), so one failed optional
> provider degrades only its own route. The pre-existing
> `/__locus_gateway_health` endpoint still returns exactly the two bytes `ok`.
>
> Liveness and readiness answer different questions and are computed
> independently:
>
> - `/__locus_gateway_liveness` answers "is the process alive?". It consults no
>   provider state, so an upstream outage can never make the process look dead.
>   It reports unready only while the process is explicitly marked as stopping.
> - `/__locus_gateway_readiness` answers "can the gateway serve traffic right
>   now?". It is seeded at startup from the configured environment table (the
>   primary environment is CORE, the rest are OPTIONAL, all initially usable)
>   and is then fed by the live request path: a 2xx marks the provider usable,
>   a transport error or a 5xx marks it unusable, and a 429 or any other 4xx is
>   NOT reported, because a throttle is not an outage. Readiness is therefore
>   per-provider-degradable: one optional provider failing degrades only that
>   route, and the gateway becomes unready only when no CORE provider is
>   usable. An operator admission drain or shutdown also makes readiness
>   unready; liveness remains healthy during a drain and reports stopping
>   only when shutdown begins.
>
> Provider readiness is opt-in through `LOCUS_OPERATIONAL_VIEWS`. When the
> views are NOT configured, provider health is unobservable rather than failed,
> so readiness reports `not-configured`/unknown instead of a permanent 503 --
> but only while every genuine serving gate is clean (admission ready, runtime
> publication complete, credential health not blocking). A genuine serving
> withdrawal (drain, shutdown, incomplete publication, a credential-health
> block, or a configured-but-unusable CORE provider) keeps readiness false
> whether or not the views are enabled. Liveness is unchanged by all of this.
>
> HTTP ingress and provider execution use separate bounded pools. A request
> releases its ingress slot when it enters a provider's admission queue, so a
> full provider queue does not hold request parsing capacity. Admission
> granted takes an execution slot; retry release returns to ingress before
> retry admission. Ordinary and control handlers have separate bounded pools,
> and a global parked-admission budget preserves normal handler headroom for
> other routes. Complete liveness request lines use
> reserved control slots; authorization remains enforced by the handlers.
> Aggregate header deadlines bound incomplete requests. Excess connections get
> a best-effort nonblocking HTTP 503. Accept-to-handler timing starts after
> accept and excludes kernel backlog time, so it is not client latency. Status
> reports handler, control, ingress and execution occupancy, admission and
> execution waiters, overload rejections, and admitted in-flight streams.
>
> The authenticated status API and readiness endpoint expose the same
> versioned operational-health snapshot. Each configured route includes its
> evidence source, last observation time, verification state, and reason. The
> dashboard labels request-outcome evidence separately from independent probe
> evidence. Readiness is passive by default: it is seeded from configured
> routes and updated by real upstream outcomes. An explicitly enabled
> `LOCUS_PROVIDER_PROBE_INTERVAL_SECONDS` sends bounded, body-free metadata
> GETs; those establish API reachability only and do not change inference
> readiness.
> **Provider outcomes** and the other operational views summarize
> observed request traffic. They do not expose request bodies or provide a raw
> all-request feed; detailed per-request records remain in the request log.
>

## Routing clients through the gateway

### Codex

Create or edit your Codex config (`~/.codex/config.toml` or the profile
config used by your launch method):

```toml
model_provider = "freeinference"

[model_providers.freeinference]
name = "FreeInference"
base_url = "http://127.0.0.1:18769/v1"
env_key = "LOCUS_API_KEY"
wire_api = "responses"
```

Set `LOCUS_API_KEY` in the Codex process environment to the Locus application
key issued for the `codex` client. Do not put a provider key in this variable;
Locus-issued keys use the `locus_...` format and are sent to the gateway as
caller authentication.

### Claude Code

Set the Anthropic base URL to the gateway:

```bash
export ANTHROPIC_BASE_URL="http://127.0.0.1:18769/anthropic"
export ANTHROPIC_AUTH_TOKEN="<Locus application key>"
```

### OpenAI-compatible clients

Set the OpenAI base URL to the gateway:

```bash
export OPENAI_BASE_URL="http://127.0.0.1:18769/v1"
export OPENAI_API_KEY="<Locus application key>"
```

## Client identity

The gateway identifies cooperative clients via the required
`X-Locus-Local-Client` header, which is consumed locally and **stripped before
sending upstream**. Set it to a stable application identity such as
`muse-code` or `codex`. Use `X-Locus-Local-Session` separately for request
correlation. Client labels are not authentication; use authenticated identity
mode for enforceable quotas or privileged priority.

## Observability

The status endpoint returns:

```json
{
  "health_state": "healthy|degraded|rate_limited",
  "active_upstream": 3,
  "active_by_client": {"claude": 2, "codex": 1},
  "active_by_priority": {"0": 2, "1": 1, "2": 0},
  "queued": 0,
  "cooldown": "no",
  "cooldown_remaining_seconds": 0.0,
  "total_requests": 42,
  "total_429s": 1,
  "total_5xxs": 0,
  "recent_5xx_count": 0,
  "recent_429_count": 0,
  "requests_last_60s": 12,
  "client_totals": {"claude": 30, "codex": 12}
}
```

If any environment uses `LOCUS_CLIENT_IDENTITY_MODE=authenticated`, status
requests must also send `X-Locus-Gateway-Status-Key` with the separate
`LOCUS_STATUS_API_KEY`. Client credentials cannot read status diagnostics.

Every proxied response also carries non-invasive gateway headers so compatible
clients can observe control-plane decisions without depending on gateway JSON:

```text
X-Locus-Gateway-State: healthy|degraded|cooldown
X-Locus-Gateway-Model: glm-5.3-flash
X-Locus-Gateway-Attempt: 1
X-Locus-Gateway-Retry-Count: 0
X-Locus-Gateway-Queue-Depth: 2
X-Locus-Gateway-Model-Active: 1
X-Locus-Gateway-Model-Limit: 1
```

Provider response bodies remain unchanged. Final provider headers such as
`Retry-After`, rate-limit metadata, and `x-request-id` are forwarded; gateway
admission failures use JSON with a gateway-specific `error_code` and
`Retry-After`.

Admission requests are logged as soon as they enter the queue, with a stable
gateway request ID and payload-free queue metadata. A disconnected caller's
queued request is withdrawn before it can reach FreeInference. Queue admission
wait is capped at 25 seconds, leaving five seconds of margin under ActiveTab's
30-second model deadline. This cap does not shorten upstream generation or SSE
stream deadlines; active streams retain their configured limits and close the
upstream response promptly when the downstream client disconnects.

Request telemetry keeps total admission acquisition time separate from queue
exposure. `entered_queue` records whether a request actually joined the
waiting queue, `queue_wait_ms` measures that queued interval, and older records
without queue-entry evidence remain unknown.

## Health states

| State | Trigger | Behavior |
|-------|---------|----------|
| `healthy` | Normal operation | Full concurrency allowed |
| `degraded` | Failure evidence spans the configured minimum number of distinct models, or the unattributed 5xx threshold is reached | Concurrency reduced; P2 background work is rejected |
| `rate_limited` | An account or model scoped 429 cooldown is active | Admission is limited according to scope and configured cooldown capacity |

Circuits and cooldowns recover as their configured probe and expiry windows allow.

## Repository structure

    gateway/          The gateway itself (see docs/ARCHITECTURE.md)
      runtime/        Request lifecycle, entry point, operator CLI, HTTP delivery
      admission*.py   Bounded admission, queueing, reservations, release accounting
      providers/      Provider adapters (FreeInference, Anthropic, OpenRouter,
                      Meta, NVIDIA NIM, Gemini, Bedrock, Groq, Cerebras, ...)
      router/         Destination selection and fallback rules
      credentials/    Managed credentials, client API keys, rotation, isolation
      security/       Caller identity, authorization, secret handling
      accounting/     Usage provenance, budgets, settlement, SQLite records
      observability/  Content-free request evidence and redaction
      batch/          Gateway-managed batch jobs
      control/        Authenticated local operator control plane
    ops/              Qualification, release staging, probes, packaging checks
    benchmarks/       Synthetic transport/throughput benchmarks and their
                      recorded results (labelled synthetic; see Performance)
    verify/           Standalone acceptance checks (not shipped in the wheel)
    docs/             Current documentation (see docs/README.md). Historical
                      audits, ledgers, and qualification reports that live at
                      the repository root or in audit/ and release-candidates/
                      are preserved as evidence and are not current docs.
    deploy/           systemd unit snippets
    test_*.py         Test suite, at the root by design: the packaging
                      contract ships the gateway package only (see
                      pyproject.toml), and ops/test_impact.py plus the
                      qualification harness select these files by name.
                      Moving them would break both, so they stay at the root.
    locus_gateway.py  Canonical entry point; fi_gateway.py is a compatibility
                      shim. Both delegate to gateway/runtime/entrypoint.py.

## Performance

No live latency or throughput claim is made in this README. Two kinds of
measurement exist and must not be confused:

- **Synthetic benchmarks** (`benchmarks/benchmark_*.py`, results in
  `benchmarks/results/`): local fixtures only. They qualify transport and
  admission behavior, not real provider latency.
- **Live comparison** (`benchmarks/compare_fi_latency.py`): sends one direct
  provider request and one through the local gateway, consumes inference
  quota, and prints timings only. Run it only for an explicitly authorized,
  bounded canary (see docs/TESTING.md).

Per-request gateway phase evidence (admission wait, transport setup, first
byte, first semantic output, total duration) is recorded in request
evidence; prefer repeated comparable samples over a single
direct-versus-gateway difference, which conflates upstream variation.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for the short version and
[docs/DEVELOPMENT.md](docs/DEVELOPMENT.md) for the full workflow.
`AGENTS.md` (and `gateway/AGENTS.md` within its subtree) is the binding
engineering contract for changes and must be followed.

## Licensing

No `LICENSE` file ships with this repository yet, so no open-source license
is granted by this checkout. If you plan to use or redistribute Locus,
confirm licensing with the maintainer before doing so. See
[CONTRIBUTING.md](CONTRIBUTING.md).

## Security reporting

See [SECURITY.md](SECURITY.md). In short: Locus is a loopback control
plane that brokers provider credentials, so treat credential-bearing
configuration as sensitive, never paste real keys into issues or logs,
and report suspected vulnerabilities privately to the maintainer rather
than opening a public issue.

## Running tests

Full methodology and qualification profiles: [docs/TESTING.md](docs/TESTING.md).

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -m pytest -q -p no:cacheprovider
```

For risk-based focused selection, `python3 ops/test_impact.py --list` shows
the existing test groups. For example, `python3 ops/test_impact.py coordinator`
prints the focused command, and `python3 ops/test_impact.py coordinator --check`
confirms that every listed test file exists. The manifest is a selector, not
evidence that a test has passed. When using a group, record its elapsed time,
result, and any failures in `TASK-LEDGER.md` so later selections can use
observed cost and coverage.

Admission behavior is tested against the live `gateway.admission.AdmissionController`
and gateway request paths. The superseded `fi_governor.py` implementation and
its standalone tests were archived outside this release checkout.

### Hosted CI

The same declared groups run in hosted CI, so CI and the local workflow
cannot drift apart: `.github/workflows/ci.yml` runs the impact groups
through `ops/run_impact_groups.py` (imports, security, routing, admission,
streaming, accounting, publication, packaging) and the Go race suite. The
candidate and endurance qualification is a SEPARATE release gate:
`.github/workflows/release-qualification.yml` qualifies one frozen commit
and verifies the attestation against that commit. The full-suite CI job is
advisory while the load-sensitive failures recorded in `TASK-LEDGER.md`
remain open.

## Reproducible packaging

The gateway core is standard-library only. Every third-party import in the
shipped code is lazy, so importing `locus_gateway` works on a bare CPython
install with no third-party distribution present.

`pyproject.toml` declares that contract:

| Extra | Purpose | Pins |
|-------|---------|------|
| (core) | The gateway itself | none |
| `credentials` | Encrypted-at-rest credential store and the OS keyring backend | `cryptography==49.0.0`, `keyring==25.7.0` |
| `toml` | TOML configuration files on Python without a stdlib `tomllib` | `tomli==2.4.0` |
| `dev` | The test suite | `pytest==9.0.3` |

The explicit package list ships every `gateway` subpackage and ships neither
the acceptance harness (`verify/`) nor the top-level test modules.

`requirements-lock.txt` pins every third-party distribution to an exact
version. There are no version ranges and no compatible-release operators, so
a rebuild from the file resolves to the same distributions.

The `packaging` impact group builds the gateway and pinned `runaway_guard`
wheels, installs them from local wheel files with `--no-index`, runs `pip check`,
and exercises the installed package against synthetic local fixtures.

### The runaway guard dependency

`runaway_guard` is a shared local project with no published distribution and
no build manifest of its own, so it cannot be installed from an index. It is
pinned by version **and** commit, and the commit pin is verified before the
artifact is built:

``@bash
python3 ops/build_runaway_guard_wheel.py \
    --source /path/to/runaway_guard \
    --commit ee3969adc03e1ad3fae7c13876873615e42a7844 \
    --outdir dist
python3 -m pip install dist/runaway_guard-0.1.0-py3-none-any.whl
``@

The wheel is byte-reproducible: entries are sorted, timestamps are fixed and
the `RECORD` carries the content hashes, so two builds of the same checkout
produce the same file. A commit pin that cannot be verified fails the build
rather than silently producing an unpinned artifact.

`gateway/guard.py` discovers the shared guard in this order:

1. `RUNAWAY_GUARD_HOME` (explicit override)
2. a sibling `runaway_guard` checkout next to the repository root
3. the repository root itself
4. an **installed** `runaway_guard` distribution on `sys.path`

The first three are the local development arrangement and keep both their
order and their precedence. The fourth is the deployment contract: a
pip-installed copy lives on `sys.path` and matches none of the checkout
paths, so without it a deployed installation would silently run with the
shared guard disabled.

## Security

- Binds to loopback (`127.0.0.1`) by default
- Never logs raw prompts or credentials
- `X-Locus-Local-*` headers are stripped before upstream forwarding
- With the explicit legacy passthrough switch enabled, provider credentials
  are supplied by clients and are not stored by Locus. Managed-credential deployments can store
  provider credentials in the configured keyring or encrypted-file backend;
  see [Credential manager](#credential-manager). SQLite stores credential
  metadata only.

## Adaptive model capacity

Each model begins at one in-flight upstream request. Stable successful responses
can add one slot at a time until `LOCUS_MODEL_CEILING`; 429s, 5xx responses,
provider-route exhaustion, and sustained latency pressure contract that model's
limit. Paused models retain queued work and recover through a single controlled
probe before increasing concurrency again.

Latency pressure is measured against a per-model baseline: the rolling median
of recent token-normalized samples. Only samples that were **not** themselves
degraded enter that window, so the baseline stays a healthy reference. A
sustained degradation therefore keeps the model's limit contracted instead of
raising the baseline until the degradation becomes invisible to itself. The
limit grows again only once the provider genuinely returns to a healthy rate.

A latency contraction is counted only when it actually reduces the limit. A
degraded signal evaluated while the limit is already at the floor of 1 is a
no-op: it is recorded separately as `latency_contraction_noops`, does not
refresh the contraction hold-down, and does not overwrite the last real
contraction's metadata. Gateway status and the dashboard expose the real
contraction count and the no-op count separately.

## Limitations

- **Machine-wide only** — coordinates clients on this machine. If the same
  FreeInference credential is used from other devices, only FreeInference's own rate limits apply.
- **Retry ownership is local** — clients should disable their own redundant
  retry loops where possible. The gateway bounds retries for each request size
  and reports final upstream errors unchanged. Large requests default to zero
  internal retries. After a large request fails upstream with a 5xx/timeout,
  an identical retry from any client receives a 503 with `Retry-After` instead
  of consuming upstream capacity; the cooldown grows to a five-minute maximum
  and clears after a successful request.
- **Failed authentication attempts are throttled per environment** — in
  `authenticated` identity mode, failed credential attempts are counted against
  the environment (not the guessed secret, which would give every distinct
  guess a fresh budget). Past the limit the gateway answers `429` until the
  sliding window decays, so a secret cannot be guessed by unbounded rotation.
  An attacker can briefly deny an environment this way, but cannot guess
  unboundedly.
- **Environment-level identity-mode override disables the security model** —
  `LOCUS_<ENV>_CLIENT_IDENTITY_MODE=cooperative` silently disables BOTH
  authentication AND all per-client permission scopes for that environment.
  It is operator-controlled, but a single environment override can turn off
  the security model for that environment.
- **Secrets shorter than 8 characters are not redacted** from upstream
  responses (see [Upstream secret redaction](#upstream-secret-redaction)).
- **A client secret containing a comma cannot be configured** —
  `LOCUS_CLIENT_CREDENTIALS` is parsed by splitting on `,`, so such a secret
  fails startup with a message about "name:secret pairs" that does not
  mention the comma.
- **Explicit legacy credential passthrough cannot verify provider-account
  ownership** — when `LOCUS_ALLOW_LEGACY_CREDENTIAL_PASSTHROUGH=1`, a client
  key is forwarded if the gateway has no route key. Keep the switch off for
  isolated provider/account credentials.
- **Cooperative identity mode is reachable only on loopback** — a
  non-loopback bind is refused at startup, so the mode is not exposed to a
  remote network. This is the mitigation that makes the cooperative mode
  acceptable today.
