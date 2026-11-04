# Usage

Operator CLI, API dialects, and worked examples. The full behavior
reference (admission, lifecycle, accounting, views) is the README;
this page collects the everyday commands in one place.

## Operator CLI

```bash
locus start [--port 18770]   # foreground gateway (Ctrl+C stops)
locus status [--json]        # readiness, admission, route state
locus dashboard              # http://127.0.0.1:18800
locus pause                  # drain: stop accepting new requests
locus resume                 # accept new requests again
locus stop [--grace N]       # graceful shutdown
locus route pause <name>     # pause one route
locus route resume <name>    # resume one route
locus admin create           # enroll first dashboard administrator
locus admin password         # change dashboard admin password
locus help                   # list commands
```

Operator commands use the authenticated local control socket; they do
not start a second service. `LOCUS_START_PAUSED=1` starts in draining
state until `locus resume`.

## API dialects

| Endpoint | Client |
|---|---|
| `POST /v1/chat/completions` | OpenAI-compatible |
| `POST /v1/messages` | Anthropic-compatible (Claude Code) |
| `POST /v1/responses` | Codex Responses API |
| `GET /v1/models` | Model discovery |
| `GET /jev/v1/models`, `POST /jev/api/alpha/decisions` | Jev / OpenRouter Decisions |

Client routing setup (Codex, Claude Code, OpenAI-compatible clients):
[README, Routing clients through the gateway](../README.md#routing-clients-through-the-gateway).

## Examples

Start the gateway, then (no provider key needed for the control-plane
examples):

```bash
locus status                                  # expect a readiness report
curl -s http://127.0.0.1:18769/v1/models      # model discovery surface
```

Live completion example (requires a configured upstream and key):

```bash
curl -s http://127.0.0.1:18769/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"<configured-model>","messages":[{"role":"user","content":"ping"}]}'
```

Replace `<configured-model>` with a model from your route configuration;
an unconfigured model is a routing error, not a gateway bug. Streaming
uses the usual `stream: true` SSE with a terminal `[DONE]`; in-stream
errors never count as a successful terminal outcome.

## Dashboard

`locus dashboard` serves the local operations dashboard on
`127.0.0.1:18800`. It is a projection of gateway evidence: live
capacity, settled usage, and honest PENDING/UNCERTAIN labels, with no
prompt or credential exposure. See [README, Operations dashboard](../README.md#operations-dashboard).
