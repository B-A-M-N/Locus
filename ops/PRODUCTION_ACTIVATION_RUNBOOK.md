# Locus production activation — operator runbook

Status: PREPARED. Nothing in this runbook has been executed against the live
service. Every step below that touches `fi-gateway.service`, the live
listener, or live provider traffic requires explicit operator authorization.

This runbook is the concrete command sequence for activating the qualified
release candidate and rolling back to the preserved rollback release. It
completes `ops/DEPLOYMENT_PLAN.md`; that document is the contract and this
runbook is its executable form.

## 0. Facts you need

| Item | Value |
|---|---|
| Live unit | `fi-gateway.service` (user unit) |
| Live listener | `127.0.0.1:18769` |
| Live PID | verify with `systemctl --user show fi-gateway.service -p MainPID` immediately before acting; the value changes when the host reboots or the unit restarts |
| Current release (rollback) | `/home/bamn/.local/share/locus/releases/e41b70da298f7098768b413f24343fe386ec65e8` |
| Current release state | health 200, liveness 200 healthy, **readiness 503** (`admission_state_unavailable`, numeric routes `"0".."6"`) |
| Candidate source | the commit recorded in the qualification report for the candidate you are activating |
| Candidate release directory | the path you pass to `ops/stage_release.py --out` |
| Operator credential sources | systemd `LoadCredential=` files; unchanged by this runbook |

The rollback release is 87 commits behind the candidate. Its readiness 503 is
a known defect in that release (a `MappingProxyType` admission map mis-read
as a non-dict, so route names were reported as integer indices). It is fixed
in the candidate source. The rollback remains a valid restoration point but
is NOT a readiness-qualified release.

## 1. Pre-cutover verification (no live traffic, safe to run)

Run from the candidate checkout. These are local filesystem and local-loopback
operations only.

```
cd /home/bamn/Locus
git log --oneline -1
git status --porcelain            # must be empty
```

Stage the candidate into a NEW immutable release directory. Do not overwrite
the rollback release.

```
python3 ops/stage_release.py \
  --commit <candidate-commit> \
  --out /home/bamn/.local/share/locus/releases/<release-id> \
  --wheel <gateway-wheel> \
  --guard-wheel <runaway-guard-wheel> \
  --source-identity <qualification-source-identity>
```

Verify the staged release on an isolated port with separate state and
synthetic credentials. This starts a real gateway process:

```
python3 ops/probe_isolated_readiness.py
```

Expected: liveness 200, readiness 200, `admission.state == "ready"`, no
numeric route names, no credential in the payload, status endpoint 401.

Record the staged identity for the cutover comparison:

```
cat /home/bamn/.local/share/locus/releases/<release-id>/release_manifest.json
```

## 2. Pre-cutover backup

Record the current state so restoration is exact:

```
systemctl --user status fi-gateway.service --no-pager
cp -a /home/bamn/.config/systemd/user/fi-gateway.service \
      /home/bamn/.config/systemd/user/fi-gateway.service.backup
cp -a /home/bamn/.config/systemd/user/fi-gateway.service.d \
      /home/bamn/.config/systemd/user/fi-gateway.service.d.backup
cp -a /home/bamn/.local/share/locus/releases/e41b70da298f7098768b413f24343fe386ec65e8/deployment_receipt.json \
      /home/bamn/.local/share/locus/releases/e41b70da298f7098768b413f24343fe386ec65e8/deployment_receipt.json.backup
```

Do NOT delete or modify the rollback release directory. Do not copy
credential values into the backup; record paths, ownership and mode only.

Confirm the rollback is intact and startable before changing the unit target:

```
ls -la /home/bamn/.local/share/locus/releases/e41b70da298f7098768b413f24343fe386ec65e8/venv/bin/python
```

## 3. Drain

Pause new admissions and wait for in-flight work to settle. The operator CLI
authenticates with the local status credential and talks to the control
socket; it resolves the credential from the local status secret file (or
`LOCUS_STATUS_API_KEY` when set), so no credential is passed on the command
line:

```
/home/bamn/.local/share/locus/releases/e41b70da298f7098768b413f24343fe386ec65e8/venv/bin/locus pause
```

If the CLI reports that operator access is not configured, the control
socket path or the status credential is not what the running service is
using. Confirm the running service's `LOCUS_CONTROL_SOCKET` and status
credential source before continuing; do not work around the failure by
disabling the control-plane check.

Wait until the authenticated status shows zero active and zero queued. If the
drain deadline expires, resolve the remaining requests with their recorded
terminal or uncertain outcomes before continuing. Do not force-kill with
unsettled work: an interrupted attempt has unknown side effects and must not
be silently replayed.

## 4. Cutover

Point the unit at the staged release. Keep the existing port and every
existing drop-in; change only the ExecStart target.

Write the drop-in:

```
cat > /home/bamn/.config/systemd/user/fi-gateway.service.d/30-candidate.conf <<'EOF'
[Service]
ExecStart=
ExecStart=/home/bamn/.local/share/locus/releases/<release-id>/venv/bin/python /home/bamn/.local/share/locus/releases/<release-id>/ops/launch_locus.py --port 18769
EOF
```

Then reload and restart:

```
systemctl --user daemon-reload
systemctl --user restart fi-gateway.service
```

**The drain does not survive the restart.** `locus pause` sets a
process-global in-memory flag; it is not persisted, and the restarted
process starts with admissions OPEN. The step-5 gate requires
`admission.state == "ready"`, which is exactly the state in which new
requests are admitted.

So between the restart in this step and the `resume` in step 6, the
gateway is serving with admissions open. Nothing in the gateway keeps
local clients' traffic out during that window. If the operator must keep
traffic out, close the listener's ingress at the boundary that owns it —
for example by binding the unit to a different port until the window is
closed, or by restricting access to `127.0.0.1:18769` at the host level
— and record which control was used. Do not rely on the pause flag: it
does not survive the restart.

## 5. Readiness gate (request-free probes only)

```
systemctl --user status fi-gateway.service --no-pager
curl -s -o /dev/null -w "health=%{http_code}\n" http://127.0.0.1:18769/__fi_gateway_status
curl -s -w "\n" http://127.0.0.1:18769/__fi_gateway_liveness
curl -s -w "\n" http://127.0.0.1:18769/__fi_gateway_readiness
python3 ops/probe_production_state.py
```

`ops/probe_production_state.py` is a read-only observation probe: it GETs
only the liveness, readiness, and status endpoints (the status endpoint is
probed twice — unauthenticated to confirm the gate, and authenticated when
a status credential is supplied to read the deployment receipt), compares
the running release identity against the current source, and classifies the
result. It sends no inference traffic and mutates nothing. Add
`--status-key` (or export `LOCUS_STATUS_API_KEY`) so the running release
identity is available; without it the probe reports the identity as
unavailable rather than guessing, and staleness cannot be assessed.

The gate PASSES only when ALL of these hold:

- exactly one PID owns `127.0.0.1:18769`
- health is reachable and the status endpoint answers with the operator
  credential
- liveness returns `healthy`
- readiness returns HTTP 200 with `admission.state == "ready"`, empty
  `unavailable_routes`, and route names that are environment identities
  (never `"0"`, `"1"`, ...)
- the startup log reports `deployed_commit` equal to the staged manifest's
  `source_commit` and `release_id` equal to the manifest's `release_id`.
  A receipt reporting `unknown` for either FAILS the gate.
- `runtime_publication.ready` is true with no `failed_effects`
- `ops/probe_production_state.py` reports `verdict=HEALTHY` (exit 0).
  `DEGRADED_READINESS`, `STALE_RELEASE`, `UNREACHABLE` or `UNKNOWN` all
  fail the gate. `STALE_RELEASE` in particular means the running release
  is not the qualified candidate.

Do not send any inference request until this gate passes.

## 6. Resume

```
/home/bamn/.local/share/locus/releases/<release-id>/venv/bin/locus resume
```

Observe content-free route evidence and terminal outcomes for the first
operator-approved bounded workload. Confirm no startup, route-publication,
settlement, or secret-redaction failure before closing the window.

## 7. Rollback

If any gate in step 5 fails, or the bounded observation in step 6 shows a
new failure:

```
/home/bamn/.local/share/locus/releases/<release-id>/venv/bin/locus pause
rm -f /home/bamn/.config/systemd/user/fi-gateway.service.d/30-candidate.conf
cp -a /home/bamn/.config/systemd/user/fi-gateway.service.backup \
      /home/bamn/.config/systemd/user/fi-gateway.service
cp -a /home/bamn/.config/systemd/user/fi-gateway.service.d.backup \
      /home/bamn/.config/systemd/user/fi-gateway.service.d
systemctl --user daemon-reload
systemctl --user restart fi-gateway.service
```

Verify the restored state:

```
systemctl --user status fi-gateway.service --no-pager
curl -s -o /dev/null -w "health=%{http_code}\n" http://127.0.0.1:18769/__fi_gateway_status
curl -s -w "\n" http://127.0.0.1:18769/__fi_gateway_liveness
curl -s -w "\n" http://127.0.0.1:18769/__fi_gateway_readiness
```

The restored rollback release answers health 200 and liveness healthy, and
readiness 503 with `admission_state_unavailable`. That 503 is the KNOWN
state of the rollback release, not a new failure. Keep traffic paused unless
the operator accepts that limitation explicitly, or unless a separately
qualified recovery release is available.

Do not delete either immutable release directory. Record the candidate
failure evidence (startup log, readiness body, status body) before
reactivating traffic.

## 8. Post-activation evidence to record

- candidate release ID, source commit, code identity, config fingerprint,
  dependency revision, PID
- gateway wheel and `runaway_guard` wheel SHA-256 digests
- readiness and liveness response bodies (content-free)
- the `ops/probe_production_state.py` verdict and JSON observation document
- the bounded observation's request count, terminal outcome categories and
  accounting-anomaly count
- the rollback release's receipt, unchanged

## Operator-only actions this runbook cannot perform

- restarting or stopping the live service
- changing live service configuration or credentials
- switching the production release target
- sending live provider inference traffic or an unapproved canary
- pushing code

All of the above were performed by an automated process during
qualification and remain unexecuted against production.
