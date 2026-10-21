# FI Gateway — Local FreeInference Account Traffic Governor

A localhost HTTP gateway that coordinates all local AI client traffic to
FreeInference. Every physical FI request from this machine passes through
one admission point, enabling global rate-limit coordination across Claude
Code, Codex, OpenCode, and other OpenAI/Anthropic-compatible clients.

## Architecture

```
Claude Code ──┐
Codex ────────┤──→ FI Gateway (127.0.0.1:18769) ──→ FreeInference
OpenCode ─────┘
```

## What it does

- **Global admission control** — shared inflight budget across all clients
- **Per-model scheduling** — starts each model at one in-flight request and
  grows only after stable upstream signals
- **429 backoff** — model-specific only when the provider declares model scope;
  otherwise enforced conservatively account-wide and labelled unknown
- **5xx circuit-breaking** — degrades gracefully on upstream failures
- **Per-client fairness** — no single client can starve others
- **Priority queueing** — primary inference > required > optional/background
- **Gateway-owned retries** — one bounded exponential-backoff retry authority
- **Retry de-prioritization** — retries yield to fresh interactive work
- **Paced recovery** — additive increase, no thundering herd
- **Rate-limit diagnostics** — preserve upstream status and safe provider IDs,
  classify cooldown versus capacity, and fail fast when cooldown exceeds budget
- **Token diagnostics** — separate wire bytes, usage-calibrated input estimates,
  and conservative admission cost; repeated large requests use keyed fingerprints
- **Full observability** — real-time status endpoint

## Supported API dialects

| Endpoint | Client |
|----------|--------|
| `POST /v1/chat/completions` | OpenAI-compatible |
| `POST /v1/messages` | Anthropic-compatible (Claude Code) |
| `POST /v1/responses` | Codex Responses API |
| `GET /v1/models` | Model discovery |

## Quick start

```bash
# Start the gateway
python3 fi_gateway.py --port 18769 --upstream https://freeinference.org

# Check health
curl http://127.0.0.1:18769/__fi_gateway_health

# View status
curl http://127.0.0.1:18769/__fi_gateway_status | python3 -m json.tool
```

## Configuration

All settings via environment variables (prefix `FI_GW_`):

| Variable | Default | Description |
|----------|---------|-------------|
| `FI_GW_PORT` | 18769 | Listen port |
| `FI_GW_BIND` | 127.0.0.1 | Bind address (loopback only) |
| `FI_GW_UPSTREAM` | https://freeinference.org | FI base URL |
| `FI_GW_PROVIDER_ID` | freeinference | Non-secret provider identity |
| `FI_GW_MAX_CONCURRENT` | 8 | Max global concurrent requests |
| `FI_GW_MAX_PER_CLIENT` | 4 | Max concurrent per client |
| `FI_GW_MAX_PER_MODEL` | 1 | Initial concurrent requests per model (adaptive) |
| `FI_GW_LATENCY_WINDOW` | 32 | Samples in the rolling latency baseline |
| `FI_GW_LATENCY_MIN_SAMPLES` | 8 | Samples required before latency can contract capacity |
| `FI_GW_LATENCY_RATIO` | 2.0 | EWMA / baseline ratio that triggers contraction |
| `FI_GW_LATENCY_HOLD` | 10 | Minimum seconds between contractions of one model |
| `FI_GW_DEGRADE_MIN_MODELS` | 2 | Distinct models failing before the whole environment degrades |
| `FI_GW_MAX_QUEUE_WAIT` | 25 | Queue wait seconds; values above 25 are capped |
| `FI_GW_MODEL_CEILING` | 0 | Adaptive per-model ceiling; 0 uses global max |
| `FI_GW_CB_THRESHOLD` | 3 | qualifying failures in the sliding window to open a route |
| `FI_GW_CB_WINDOW` | 10 | Circuit failure window in seconds |
| `FI_GW_CB_RECOVERY` | 30 | Base OPEN cooldown before a probe |
| `FI_GW_CB_MAX_RECOVERY` | 300 | Maximum bounded recovery backoff |
| `FI_GW_CB_PROBE_MAX` | 1 | Maximum concurrent HALF_OPEN probes |
| `FI_GW_COOLDOWN_BASE` | 5 | Base cooldown seconds after 429 |
| `FI_GW_COOLDOWN_MAX` | 120 | Max cooldown seconds (legacy spelling; still the duration) |
| `FI_GW_COOLDOWN_MAX_SECONDS` | 120 | Max cooldown seconds (explicit spelling, wins if both set) |
| `FI_GW_COOLDOWN_MAX_CONCURRENT` | 1 | Max concurrent requests during cooldown |
| `FI_GW_429_STREAK_RESET` | 300 | Idle seconds before a new 429 starts a fresh cooldown streak |
| `FI_GW_RETRY_BASE` | 1 | Initial gateway retry backoff seconds |
| `FI_GW_RETRY_MAX` | 30 | Maximum gateway retry backoff seconds |
| `FI_GW_RETRY_JITTER` | 0.1 | Retry backoff jitter ratio |
| `FI_GW_LOG_FILE` | (auto) | Path to JSONL request log |
| `FI_GW_LOG_ENABLED` | 1 | Enable request logging |

Latency samples are normalised to **seconds per output token** when the provider
reports a token count, and fall back to raw service seconds when it does not.
`model_capacity.<model>.latency_basis` in `/__fi_gateway_status` reports which is
in effect, so the exposed EWMA and baseline figures are always interpretable.
Raw duration alone cannot distinguish a 60s generation that produced 2700 tokens
from a 30s stall that produced 50, which is why the normalisation exists.

### Per-environment limits

Environments otherwise share one `GatewayConfig`, so they get separate circuits
and cooldowns but **one concurrency policy** — a slower upstream receives exactly
the same slots as a fast one. `FI_GW_<NAME>_<SETTING>` overrides any limit for a
single environment, where `<NAME>` is the environment name uppercased with hyphens
replaced by underscores:

| Suffix | Overrides |
|---|---|
| `MAX_CONCURRENT` | `max_concurrent_global` |
| `MAX_PER_MODEL` | `max_concurrent_per_model` |
| `MODEL_CEILING` | `model_max_concurrent` |
| `MAX_QUEUE_WAIT` | `max_queue_wait_seconds` |
| `DEGRADED_MAX` | `degraded_max_concurrent` |
| `COOLDOWN_MAX_CONCURRENT` / `COOLDOWN_MAX_SECONDS` | the cooldown settings |
| `LATENCY_RATIO` / `LATENCY_HOLD` | the contraction settings |
| `DEGRADE_MIN_MODELS` | `environment_degradation_min_models` |
| `MAX_QUEUED_PER_CLIENT` | `max_queued_per_client` |
| `MAX_CLIENT_HISTORY` | `max_client_history` |
| `CLIENT_IDENTITY_MODE` | `client_identity_mode` |

Only variables actually set are overridden, so an environment with no settings is
unchanged, and a value that will not parse is dropped rather than crashing
startup. Example — give staging its own policy without touching production:

```
Environment=FI_GW_STAGING_MAX_PER_MODEL=4
```

### Client identity: cooperative by default, authenticated opt-in

`max_concurrent_per_client` and `max_queued_per_client` are **cooperative
fairness limits**, not process isolation. The client label comes from the
caller-supplied `X-FI-Local-Client` header, so a client can mint a new identity
per request and take a fresh budget each time. The limits still hold against a
client that keeps a stable label, and rotating labels can never exceed the
enforced `max_concurrent_global` or `max_queue_size` — those are the real
protection against arbitrary identity rotation.

Labels are validated, never truncated. Truncation used to collapse two labels
sharing a 64-character prefix into one fairness bucket; an overlong or malformed
label is now a `400 invalid_client_identity` before admission.

For mutually untrusted local processes, enable authenticated mode:

```
Environment=FI_GW_CLIENT_IDENTITY_MODE=authenticated
Environment=FI_GW_CLIENT_CREDENTIALS=codex:SECRET_A,claude:SECRET_B
```

Authenticated mode discards the caller's label and resolves identity from the
`X-FI-Gateway-Credential` header, compared in constant time against the
operator-managed pairs. The credential is separate from the FI upstream API key
and is stripped before the request is forwarded upstream. A missing or invalid
credential is rejected — it never falls back to cooperative mode, which would let
a caller opt out of authentication by omitting the header.

Per-client accounting is bounded: `_client_inflight` and `_client_queued` drop an
identity once it reaches zero, and `_client_total` evicts historical identities
past `max_client_history` into an aggregate bucket while keeping global request
totals exact.

## Routing clients through the gateway

### Codex

Create or edit your Codex config (`~/.codex/config.toml` or the profile
config used by your launch method):

```toml
model_provider = "freeinference"

[model_providers.freeinference]
name = "FreeInference"
base_url = "http://127.0.0.1:18769/v1"
env_key = "FREEINFERENCE_API_KEY"
wire_api = "responses"
```

### Claude Code

Set the Anthropic base URL to the gateway:

```bash
export ANTHROPIC_BASE_URL="http://127.0.0.1:18769/anthropic"
```

### OpenAI-compatible clients

Set the OpenAI base URL to the gateway:

```bash
export OPENAI_BASE_URL="http://127.0.0.1:18769/v1"
```

## Client identity

The gateway identifies clients via the `X-FI-Local-Client` header, which
is consumed locally and **stripped before sending upstream**. Set it to:
`claude`, `codex`, `opencode`, or any client name.

If not provided, the gateway logs the client as `unknown`.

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

Every proxied response also carries non-invasive gateway headers so compatible
clients can observe control-plane decisions without depending on gateway JSON:

```text
X-FI-Gateway-State: healthy|degraded|cooldown
X-FI-Gateway-Model: glm-5.3-flash
X-FI-Gateway-Attempt: 1
X-FI-Gateway-Retry-Count: 0
X-FI-Gateway-Queue-Depth: 2
X-FI-Gateway-Model-Active: 1
X-FI-Gateway-Model-Limit: 1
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

## Health states

| State | Trigger | Behavior |
|-------|---------|----------|
| `healthy` | Normal operation | Full concurrency allowed |
| `degraded` | 3+ 5xx in 10s window | Concurrency reduced, P2 background rejected |
| `rate_limited` | 429 received | P0 only, concurrency = 1, cooldown timer |

States auto-recover after conditions clear.

## Running tests

```bash
python3 -m pytest test_fi_governor_comprehensive.py test_fi_gateway_integration.py -v
```

## Security

- Binds to loopback (`127.0.0.1`) by default
- Never logs raw prompts or credentials
- `X-FI-Local-*` headers are stripped before upstream forwarding
- No credentials stored in the gateway — clients pass through their own auth

## Adaptive model capacity

Each model begins at one in-flight upstream request. Stable successful responses
can add one slot at a time until `FI_GW_MODEL_CEILING`; 429s, 5xx responses,
provider-route exhaustion, and sustained latency pressure contract that model's
limit. Paused models retain queued work and recover through a single controlled
probe before increasing concurrency again.

## Limitations

- **Machine-wide only** — coordinates clients on this machine. If the same
  FI credential is used from other devices, only FI's own rate limits apply.
- **Retry ownership is local** — clients should disable their own redundant
  retry loops where possible. The gateway bounds retries for each request size
  and reports final upstream errors unchanged.
