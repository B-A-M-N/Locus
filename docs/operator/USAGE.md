# Usage

Operator CLI, API dialects, and worked examples. The full behavior
reference (admission, lifecycle, accounting, views) is the README;
this page collects the everyday commands in one place.

## Operator CLI

```bash
locus start [--port 18770]   # foreground gateway (Ctrl+C stops)
locus status [--json]        # readiness, admission, route state
locus dashboard              # verify and open the managed UI
locus dashboard --no-open    # verify and print the URL
locus dashboard --port 18800 # select the loopback port
locus dashboard --serve      # explicitly run a foreground dashboard server
locus pause                  # drain: stop accepting new requests
locus resume                 # accept new requests again
locus stop [--grace N]       # graceful shutdown (0–3600 seconds; default 30)
locus route pause <name>     # pause one route
locus route resume <name>    # resume one route
locus admin create           # enroll first dashboard administrator
locus admin password         # change dashboard admin password
locus help                   # list commands
```

Operator commands use the authenticated local control socket; they do
not start a second service. `LOCUS_START_PAUSED=1` starts in draining
state until `locus resume`.

`locus status` reports three separate things: whether the gateway process
responds, whether global admission is open, and each route's admission,
provider-health, and circuit state. A running process can have paused
admission or unhealthy routes.

`locus start` runs the gateway in the foreground. `locus stop` requests a
graceful shutdown of the connected gateway process; neither command manages
systemd units. Process-local pause state survives runtime publication in the
same process, but resets on process restart unless the service starts with
`LOCUS_START_PAUSED=1`. Use the configured service manager for daemon lifecycle
operations.
If stop reports that its receipt was lost, the shutdown outcome is unknown;
inspect process status before issuing another stop.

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

Start the gateway and issue an application key for the configured client.
The examples use that Locus key; they do not use or expose a provider key:

```bash
locus status                                  # expect a readiness report
export LOCUS_API_KEY='locus_<key-id>_<secret>'
curl -s http://127.0.0.1:18769/v1/models \
  -H "Authorization: Bearer $LOCUS_API_KEY"
```

Live completion example (requires a configured upstream and key):

```bash
curl -s http://127.0.0.1:18769/v1/chat/completions \
  -H "Authorization: Bearer $LOCUS_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"<configured-model>","messages":[{"role":"user","content":"ping"}]}'
```

Replace `<configured-model>` with a model from your route configuration;
an unconfigured model is a routing error, not a gateway bug. Streaming
uses the usual `stream: true` SSE with a terminal `[DONE]`; in-stream
errors never count as a successful terminal outcome.
These bearer examples require the Locus application-key store to be enabled.
For a cooperative client without an application key, send its configured
`X-Locus-Local-Client` identity header instead. In authenticated identity mode,
use the configured `X-Locus-Gateway-Credential` when you are not using an
application key.

## Dashboard

`locus dashboard` checks the existing dashboard listener on
`127.0.0.1:18800` and opens it in the default browser; it never starts a
second server. Use `--serve` only to run a foreground development server.
The dashboard is a projection of gateway evidence: live
capacity, settled usage, and honest PENDING/UNCERTAIN labels, with no
prompt or credential exposure. See [README, Operations dashboard](../README.md#operations-dashboard).
